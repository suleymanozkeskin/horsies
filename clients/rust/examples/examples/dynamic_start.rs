//! A task that starts a workflow of the app with the region of its input:
//! the task does not wait for the workflow (a wait inside a task is refused);
//! it returns the workflow id, and the demo reads the workflow's result by
//! that id.
//!
//! ```text
//! cargo run -p perennial-examples --example dynamic_start -- worker
//! cargo run -p perennial-examples --example dynamic_start -- demo
//! ```

use std::process::ExitCode;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Client, Definitions, Execution, Graph, GraphBuilder, GraphEnd,
    GraphSpec, NoError, NodeValue, PerennialError, RunDeadline, SendOutcome, StartOutcome, Task,
    TaskSpec, WaitAnswer, WorkflowRunId,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};
use serde::{Deserialize, Serialize};

/// The codes of `start_report`'s own errors.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
pub enum ReportCode {
    #[perennial(code = "SPEC_REFUSED")]
    SpecRefused,
    #[perennial(code = "START_FAILED")]
    StartFailed,
}

pub struct FetchSales;

#[perennial::task]
impl Task for FetchSales {
    const NAME: &'static str = "fetch_sales";
    type Input = String;
    type Output = u64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, region: String) -> Result<u64, AttemptStop<NoError>> {
        Ok(u64::try_from(region.len()).unwrap_or(0) * 1_000)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FormatInput {
    pub sales: NodeValue<u64>,
}

pub struct FormatReport;

#[perennial::task]
impl Task for FormatReport {
    const NAME: &'static str = "format_report";
    type Input = FormatInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: FormatInput) -> Result<String, AttemptStop<NoError>> {
        let cents = input.sales.into_inner();
        Ok(format!("sales: {cents} cents"))
    }
}

pub struct RegionalReport;

#[perennial::workflow]
impl Graph for RegionalReport {
    const NAME: &'static str = "regional_report";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::After(Duration::from_secs(3_600)),
            "check".to_owned(),
        )
    }

    fn build(g: &mut GraphBuilder, region: String) -> GraphEnd<String> {
        let sales = g.task("fetch_sales", FetchSales::node_call(region));
        let report = g.task(
            "format_report",
            FormatReport::node_call(FormatInput {
                sales: sales.value(),
            }),
        );
        g.end(&report, AllOf::new().completed(&report))
    }
}

pub struct StartReport;

#[perennial::task]
impl Task for StartReport {
    const NAME: &'static str = "start_report";
    type Input = String;
    type Output = String;
    type Error = ReportCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(attempt: Attempt, region: String) -> Result<String, AttemptStop<ReportCode>> {
        match attempt.app().start(RegionalReport::call(region)).await {
            StartOutcome::Started(started) => Ok(started.run.id().to_string()),
            StartOutcome::NotStarted(_) => Err(ReportCode::StartFailed.into()),
            StartOutcome::MaybeStarted(_) => Err(ReportCode::SpecRefused.into()),
        }
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<FetchSales>()
        .task::<FormatReport>()
        .task::<StartReport>()
        .graph::<RegionalReport>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(isolated_worker())?)
        .map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let limit = Duration::from_secs(60);
        let started = match app.send(StartReport::call("emea".to_owned())).await {
            SendOutcome::Sent(sent) => sent.run,
            SendOutcome::NotSent(reason) => return Err(format!("not sent: {reason:?}").into()),
            SendOutcome::MaybeSent(maybe) => return Err(format!("maybe sent: {maybe:?}").into()),
        };
        let workflow_id = match app.wait(&started, limit).await {
            Ok(WaitAnswer::Completed(workflow_id)) => workflow_id,
            Ok(WaitAnswer::StillOpen(_)) => return Err("start_report still open".into()),
            Err(error) => return Err(format!("start_report failed: {error}").into()),
        };
        println!("start_report started workflow {workflow_id}");
        let id: WorkflowRunId = workflow_id.parse().map_err(|error| format!("{error}"))?;
        let run = RegionalReport::ref_of(id);
        match app.wait(&run, limit).await {
            Ok(WaitAnswer::Completed(report)) => println!("{report}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("the report is still open"),
            Err(error) => println!("the report failed: {error}"),
        }
        Ok(())
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    match build_app() {
        Ok(app) => main_of(app, demo).await,
        Err(error) => {
            eprintln!("the app config is refused: {error}");
            ExitCode::FAILURE
        }
    }
}
