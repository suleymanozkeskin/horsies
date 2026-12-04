// The graph workflow DSL over the generated helpers: a node per task, a
// result passed with `arg_from` (the receiving type `TaskOutcome`), the
// graph context, a builder attribute with and without input, a child graph
// node with `set` and `arg_from`, a builder without output, and the closure
// form with a derived input.
use std::convert::Infallible;

use horsies::{
    graph_workflow_builder, task, AppConfig, GraphContext, GraphWorkflowBuilder,
    GraphWorkflowInput, GraphWorkflowSpec, GraphWorkflowSpecBuilder, Horsies, HorsiesError,
    NoGraphOutput, OnError, TaskError, TaskOutcome,
};

#[derive(serde::Serialize, serde::Deserialize)]
struct Order {
    order_id: u32,
}

#[task("produce")]
async fn produce(order: Order) -> Result<f64, TaskError<Infallible>> {
    Ok(f64::from(order.order_id))
}

#[task("consume")]
async fn consume(total: TaskOutcome<f64, Infallible>) -> Result<String, TaskError<Infallible>> {
    match total {
        TaskOutcome::Succeeded(value) => Ok(value.to_string()),
        TaskOutcome::Failed(_error) => Ok(String::new()),
    }
}

#[task("summarize", workflow_context)]
async fn summarize(workflow_context: GraphContext) -> Result<u32, TaskError<Infallible>> {
    Ok(u32::try_from(workflow_context.node_index()).unwrap_or(0))
}

#[graph_workflow_builder("pipeline")]
fn pipeline(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let produced = g.task(produce::node().set(produce::fields::order(), Order { order_id: 7 })?)?;
    let consumed = g.task(consume::node().arg_from(consume::fields::total(), produced))?;
    let _summary = g.task(
        summarize::node()
            .waits_for(consumed)
            .graph_context_from([consumed]),
    )?;
    g.on_error(OnError::Pause);
    g.finish(consumed)
}

#[graph_workflow_builder("report")]
fn report(
    mut g: GraphWorkflowSpecBuilder,
    total: TaskOutcome<f64, Infallible>,
    region: String,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let _ = region;
    let consumed = g.task(consume::node().set(consume::fields::total(), total)?)?;
    g.finish(consumed)
}

#[graph_workflow_builder("parent")]
fn parent(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let produced = g.task(produce::node().set(produce::fields::order(), Order { order_id: 1 })?)?;
    let reported = g.graph_workflow(
        report::node()
            .node_id("report")
            .set(report::fields::region(), "eu".to_owned())?
            .arg_from(report::fields::total(), produced),
    );
    g.graph_workflow(pipeline::node().waits_for(reported));
    g.finish_without_output()
}

#[derive(serde::Serialize, serde::Deserialize, GraphWorkflowInput)]
struct ChainInput {
    order_id: u32,
}

fn register_chain(app: &mut Horsies) -> Result<GraphWorkflowBuilder<ChainInput, f64>, HorsiesError> {
    app.register_graph_workflow_builder(
        "chain",
        |mut g: GraphWorkflowSpecBuilder, input: ChainInput| {
            let produced = g.task(
                produce::node().set(produce::fields::order(), Order { order_id: input.order_id })?,
            )?;
            g.finish(produced)
        },
    )
}

fn main() {
    let Ok(mut app) = Horsies::new(AppConfig::from_database_url(
        "postgresql://localhost/horsies",
        horsies::OutageTolerance::none(),
        horsies::KeyHorizon::from_days(1).expect("one day is a key horizon"),
    )) else {
        return;
    };
    let _produce = produce::register(&mut app);
    let _consume = consume::register(&mut app);
    let _summarize = summarize::register(&mut app);
    let _pipeline: Result<GraphWorkflowBuilder<(), String>, HorsiesError> =
        pipeline::register(&mut app);
    let _report = report::registration()
        .add_check_case(report::Input {
            total: TaskOutcome::Succeeded(1.0),
            region: "eu".to_owned(),
        })
        .register(&mut app);
    let _parent = parent::register(&mut app);
    let Ok(chain) = register_chain(&mut app) else {
        return;
    };
    let _spec: Result<GraphWorkflowSpec<String>, HorsiesError> = pipeline::build(&app);
    let _start = pipeline::start(&app);
    let _handle = pipeline::handle(&app, horsies::__private::Uuid::nil());
    let _token = ChainInput::field_order_id();
    let _node: horsies::GraphWorkflowNode<ChainInput, f64> = chain.node();
    let _chain_start = chain.start(ChainInput { order_id: 3 });
}
