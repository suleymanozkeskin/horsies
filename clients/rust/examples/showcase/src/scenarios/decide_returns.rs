//! The decisions that the waiting review runs need: each damaged item is
//! written off, and each waiting refund is refused.

use std::convert::Infallible;

use perennial::{
    Client, DurableFunction, KeyedSignalOutcome, PageRequest, PublishedReadAnswer, Reason,
    RunFilter, RunSummary, Signal, Value, WorkflowRunId,
};

use crate::settings::resolve_database_settings;
use crate::workflows::fraud_review::{FraudReview, RefundDecision, REFUND_DECISION};
use crate::workflows::returns_review::{ReturnDecision, ReturnsReview, RETURN_DECISION};
use crate::workflows::{ReviewStage, REVIEW_STAGE};

use super::{bullet, heading, register_runtime, ScenarioResult};

/// The runs of one page of the list.
const PAGE_SIZE: u32 = 100;

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing: decide returns");
    let settings = resolve_database_settings().map_err(|error| error.to_string())?;
    let app = register_runtime(settings.sqlx_url())?;
    let decided = decide_all(&app).await;
    app.close().await;
    decided
}

async fn decide_all(app: &Client) -> ScenarioResult<()> {
    heading("returns_review: write off");
    decide::<ReturnsReview, _>(app, RETURN_DECISION, ReturnDecision::WriteOff).await?;
    heading("fraud_review: refuse the refund");
    decide::<FraudReview, _>(app, REFUND_DECISION, RefundDecision::Refuse).await
}

/// Decides each open run of the workflow `D` that waits for a person.
async fn decide<D: DurableFunction, P: Value + Copy>(
    app: &Client,
    signal: Signal<P, Infallible>,
    decision: P,
) -> ScenarioResult<()> {
    let runs = open_runs(app, D::NAME).await?;
    if runs.is_empty() {
        bullet("no open run");
    }
    for run in runs {
        let text = run.to_string();
        let answer = decide_run::<D, P>(app, run, signal, decision).await?;
        bullet(format!("{text}: {answer}"));
    }
    Ok(())
}

/// The runs of the workflow `name` that are active.
async fn open_runs(app: &Client, name: &str) -> ScenarioResult<Vec<WorkflowRunId>> {
    let filter = RunFilter::open_workflow_runs()
        .name(name)
        .states(&[perennial::OpenWorkflowRunState::Active]);
    let mut runs = Vec::new();
    let mut request = PageRequest::first(PAGE_SIZE);
    loop {
        let page = app
            .ops()
            .list_runs(filter.clone(), request)
            .await
            .map_err(|reason| format!("the runs of {name} were not read: {}", reason.code()))?;
        runs.extend(page.items.into_iter().filter_map(|row| match row {
            RunSummary::Workflow(row) => Some(row.run_id),
            RunSummary::Task(_) => None,
        }));
        match page.next_page {
            Some(cursor) => request = PageRequest::after(cursor, PAGE_SIZE),
            None => return Ok(runs),
        }
    }
}

/// Signals one run when it waits for a person. A second call writes nothing:
/// the dedup key names the run.
async fn decide_run<D: DurableFunction, P: Value + Copy>(
    app: &Client,
    id: WorkflowRunId,
    signal: Signal<P, Infallible>,
    decision: P,
) -> ScenarioResult<String> {
    let dedup_key = format!("decide:{id}");
    let run = D::ref_of(id);
    match app.published(&run, REVIEW_STAGE).await {
        Ok(PublishedReadAnswer::Published(ReviewStage::WaitingForPerson)) => {}
        Ok(PublishedReadAnswer::Published(ReviewStage::Decided)) => {
            return Ok("has its decision".to_owned())
        }
        Ok(PublishedReadAnswer::NotPublishedYet) => {
            return Ok("does not wait for a person".to_owned())
        }
        Err(reason) => return Err(format!("the stage was not read: {}", reason.code())),
    }
    let call = signal.with(decision).dedup_key(&dedup_key);
    Ok(match app.signal(&run, call).await {
        KeyedSignalOutcome::Signaled(signaled) => format!("decision sent: {:?}", signaled.delivery),
        KeyedSignalOutcome::NotSignaled(reason) => format!("decision refused: {}", reason.code()),
        KeyedSignalOutcome::MaybeKeyedSignaled(maybe) => {
            format!("reply lost, run this again: {}", maybe.reason)
        }
    })
}
