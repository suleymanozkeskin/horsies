//! The workflow detail of the web UI reports the segment fill warning at the declared segment limit of the durable
//! function version.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL` (`perennial_test_support::database::TestDatabase`,
//! named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops it at the end.

use std::time::Duration;

use perennial::{
    Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError, RunStop, StartOutcome,
    TestRuntime, TestSettings, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_core::text_forms::WorkflowRunIdText;
use perennial_test_support::database::TestDatabase;

const SEGMENT_STEPS: u32 = 4;

struct SegmentFlow;

#[perennial::workflow]
impl DurableFunction for SegmentFlow {
    const NAME: &'static str = "web_ui_segment_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(15 * 60))
            .max_steps_per_segment(SEGMENT_STEPS)
    }

    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        for _ in 0..SEGMENT_STEPS {
            let _now = ctx.now().await;
        }
        Ok(input)
    }
}

fn uuid_of(run: &perennial::WorkflowRunId) -> String {
    let text = run.to_string();
    let parsed = WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|error| panic!("the run id text {text:?} does not parse: {error:?}"));
    parsed.0.to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_web_workflow_detail_carries_the_declared_segment_fill_warning() {
    let database = TestDatabase::create().await;
    let definitions = Definitions::new().durable_function::<SegmentFlow>();
    let answer: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions,
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let started = match runtime
                .app()
                .start(SegmentFlow::call("segment".to_owned()))
                .await
            {
                StartOutcome::Started(started) => started,
                other @ (StartOutcome::NotStarted(_) | StartOutcome::MaybeStarted(_)) => {
                    panic!("start segment flow: {other:?}")
                }
            };
            let steps = runtime
                .run_until_idle(100)
                .await
                .expect("the test runtime goes idle");
            assert!(steps >= 1, "the test runtime ran no step");
            let web = runtime.app().ops().web_ui(
                perennial::WebAccess::checked_by(|_| async {
                    Ok(perennial::WebAccessLevel::ViewAndCommand)
                }),
                false,
            );
            let path = format!("/api/workflows/{}", uuid_of(started.run.id()));
            let answer = web
                .handle(perennial::WebUiRequest::get(path.as_str()))
                .await;
            let body = String::from_utf8_lossy(&answer.body);
            assert_eq!(answer.status, 200, "{path}: {body}");
            let detail: serde_json::Value = serde_json::from_str(&body)
                .unwrap_or_else(|error| panic!("{path}: {error}: {body}"));
            assert_eq!(
                detail["run"]["segment_fill_warning"],
                serde_json::json!({
                    "segment": 1,
                    "steps_used": SEGMENT_STEPS,
                    "step_limit": SEGMENT_STEPS,
                }),
                "{detail}"
            );
            Ok(())
        },
    )
    .await;
    answer.expect("the test scope");
}
