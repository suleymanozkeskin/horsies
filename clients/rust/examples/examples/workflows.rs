//! A workflow: a graph of task nodes whose results feed later nodes.
//! `load_prices` runs first; `sum_prices` and `count_items` take its result
//! and run side by side; `summarize` takes both.
//!
//! ```text
//! cargo run -p perennial-examples --example workflows -- worker
//! cargo run -p perennial-examples --example workflows -- demo
//! ```

use std::process::ExitCode;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Client, Definitions, Execution, Graph, GraphBuilder, GraphEnd,
    GraphSpec, NoError, NodeValue, RunDeadline, StartOutcome, Task, TaskSpec, WaitAnswer,
};
use perennial_examples::{config_with, isolated_worker, main_of, DemoFuture};
use serde::{Deserialize, Serialize};

/// The order that the demo prices.
const ORDER_ID: u32 = 42;

pub struct LoadPrices;

#[perennial::task]
impl Task for LoadPrices {
    const NAME: &'static str = "load_prices";
    type Input = u32;
    type Output = Vec<u64>;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, order_id: u32) -> Result<Vec<u64>, AttemptStop<NoError>> {
        Ok(vec![u64::from(order_id), 250, 1_200])
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PricesInput {
    pub prices: NodeValue<Vec<u64>>,
}

pub struct SumPrices;

#[perennial::task]
impl Task for SumPrices {
    const NAME: &'static str = "sum_prices";
    type Input = PricesInput;
    type Output = u64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: PricesInput) -> Result<u64, AttemptStop<NoError>> {
        Ok(input.prices.into_inner().iter().sum())
    }
}

pub struct CountItems;

#[perennial::task]
impl Task for CountItems {
    const NAME: &'static str = "count_items";
    type Input = PricesInput;
    type Output = usize;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: PricesInput) -> Result<usize, AttemptStop<NoError>> {
        Ok(input.prices.into_inner().len())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryInput {
    pub total: NodeValue<u64>,
    pub count: NodeValue<usize>,
}

pub struct Summarize;

#[perennial::task]
impl Task for Summarize {
    const NAME: &'static str = "summarize";
    type Input = SummaryInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: SummaryInput) -> Result<String, AttemptStop<NoError>> {
        let total = input.total.into_inner();
        let count = input.count.into_inner();
        Ok(format!("{count} items, {total} cents"))
    }
}

pub struct OrderSummary;

#[perennial::workflow]
impl Graph for OrderSummary {
    const NAME: &'static str = "order_summary";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = String;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<String> {
        let load = g.task("load_prices", LoadPrices::node_call(ORDER_ID));
        let total = g.task_after(
            "sum_prices",
            SumPrices::node_call(PricesInput {
                prices: load.value(),
            }),
            AllOf::new().completed(&load),
        );
        let count = g.task_after(
            "count_items",
            CountItems::node_call(PricesInput {
                prices: load.value(),
            }),
            AllOf::new().completed(&load),
        );
        let summary = g.task_after(
            "summarize",
            Summarize::node_call(SummaryInput {
                total: total.value(),
                count: count.value(),
            }),
            AllOf::new().completed(&total).completed(&count),
        );
        g.end(&summary, AllOf::new().completed(&summary))
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<LoadPrices>()
        .task::<SumPrices>()
        .task::<CountItems>()
        .task::<Summarize>()
        .graph::<OrderSummary>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(isolated_worker())?)
        .map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let run = match app.start(OrderSummary::call(())).await {
            StartOutcome::Started(started) => started.run,
            StartOutcome::NotStarted(reason) => {
                return Err(format!("not started: {reason:?}").into());
            }
            StartOutcome::MaybeStarted(maybe) => {
                return Err(format!("maybe started: {maybe:?}").into());
            }
        };
        println!("started workflow {}", run.id());
        match app.wait(&run, Duration::from_secs(60)).await {
            Ok(WaitAnswer::Completed(summary)) => println!("summary: {summary}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("the workflow is still open"),
            Err(error) => println!("the workflow failed: {error}"),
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
