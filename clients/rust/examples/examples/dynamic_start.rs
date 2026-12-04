//! A task that starts a graph workflow builder with a run-time input: the
//! region of the report is the task's input. The task does not wait for the
//! workflow (a wait inside a task is refused); it returns the workflow id,
//! and the demo reads the workflow's result by that id.
//!
//! ```text
//! cargo run -p horsies-examples --example dynamic_start -- worker --profile default
//! cargo run -p horsies-examples --example dynamic_start -- demo
//! ```

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::process::ExitCode;
use std::time::Duration;

use horsies::{
    graph_workflow_builder, task, AppConfig, CustomErrorCode, GraphWorkflowSpec,
    GraphWorkflowSpecBuilder, Horsies, HorsiesError, TaskError, TaskOutcome, TaskRuntime,
    WaitLimit,
};
use horsies_examples::{
    app_refused, database_url, isolated_profile, main_of, DemoResult, DEFAULT_PROFILE,
};
use uuid::Uuid;

/// The codes of `start_report`'s own errors.
#[derive(Debug, Clone, PartialEq, CustomErrorCode)]
enum ReportCode {
    BuilderNotFound,
    StartFailed,
}

#[task("fetch_sales")]
async fn fetch_sales(region: String) -> Result<u64, TaskError<Infallible>> {
    Ok(u64::try_from(region.len()).unwrap_or(0) * 1_000)
}

#[task("format_report")]
async fn format_report(
    sales: TaskOutcome<u64, Infallible>,
) -> Result<String, TaskError<Infallible>> {
    match sales {
        TaskOutcome::Succeeded(cents) => Ok(format!("sales: {cents} cents")),
        TaskOutcome::Failed(error) => Ok(format!("no sales figure: {error}")),
    }
}

/// The graph workflow builder of the report of `region`. The builder runs
/// its build at each start, with the region of that start.
#[graph_workflow_builder("regional_report")]
fn regional_report(
    mut g: GraphWorkflowSpecBuilder,
    region: String,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let sales = g.task(fetch_sales::node().set(fetch_sales::fields::region(), region)?)?;
    let report = g.task(format_report::node().arg_from(format_report::fields::sales(), sales))?;
    g.finish(report)
}

#[task("start_report")]
async fn start_report(rt: TaskRuntime, region: String) -> Result<Uuid, TaskError<ReportCode>> {
    // The runtime gives the builder in the app that runs the task.
    let builder = regional_report::builder(&rt)
        .map_err(|missing| TaskError::custom(ReportCode::BuilderNotFound, missing.to_string()))?;
    let handle = builder
        .start(regional_report::Input { region })
        .await
        .map_err(|error| TaskError::custom(ReportCode::StartFailed, error.to_string()))?;
    Ok(handle.run_id())
}

fn build_app() -> Result<Horsies, HorsiesError> {
    let mut config = AppConfig::from_database_url(
        database_url(),
        horsies::OutageTolerance::none(),
        horsies::KeyHorizon::from_days(1)?,
    );
    config.worker_profiles = BTreeMap::from([(DEFAULT_PROFILE.to_owned(), isolated_profile())]);
    let mut app = Horsies::new(config)?;
    let _fetch_sales = fetch_sales::register(&mut app)?;
    let _format_report = format_report::register(&mut app)?;
    // A builder with input needs a check case: `check` and the worker
    // start build the spec from it.
    let _regional_report = regional_report::registration()
        .add_check_case(regional_report::Input {
            region: "emea".to_owned(),
        })
        .register(&mut app)?;
    let _start_report = start_report::register(&mut app)?;
    Ok(app)
}

async fn demo(app: Horsies) -> DemoResult {
    let limit = WaitLimit::Within(Duration::from_secs(60));
    let started = start_report::send(&app, "emea".to_owned()).await?;
    let workflow_id = match started.get(limit).await? {
        TaskOutcome::Succeeded(workflow_id) => workflow_id,
        TaskOutcome::Failed(error) => {
            println!("start_report failed: {error}");
            return Ok(());
        }
    };
    println!("start_report started workflow {workflow_id}");
    match regional_report::handle(&app, workflow_id)
        .get(limit)
        .await?
    {
        TaskOutcome::Succeeded(report) => println!("{report}"),
        TaskOutcome::Failed(error) => println!("the report failed: {error}"),
    }
    Ok(())
}

fn main() -> ExitCode {
    match build_app() {
        Ok(app) => main_of(app, demo),
        Err(error) => app_refused(&error),
    }
}
