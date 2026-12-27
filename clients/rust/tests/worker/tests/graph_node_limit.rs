//! Graph node limit check: a graph of 10,001 nodes is refused with GRAPH_TOO_MANY_NODES.

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec,
    NoError, Retention, RunDeadline, Task, TaskSpec, check,
};

const GRAPH_NODE_LIMIT: usize = 10_000;

struct LimitStep;
#[perennial::task]
impl Task for LimitStep {
    const NAME: &'static str = "rust_graph_node_limit_step";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30)).retention(Retention::days(1))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct TooManyNodesGraph;
#[perennial::workflow]
impl Graph for TooManyNodesGraph {
    const NAME: &'static str = "rust_graph_over_node_limit";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, 1)
            .retention(Retention::days(1))
    }
    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<i64> {
        let first = g.task("n0", LimitStep::node_call(input));
        for i in 1..=GRAPH_NODE_LIMIT {
            let _ = g.task(format!("n{i}"), LimitStep::node_call(i as i64));
        }
        g.end(&first, AllOf::new().completed(&first))
    }
}

#[test]
fn more_nodes_than_the_limit_are_refused() {
    let defs = Definitions::new()
        .task::<LimitStep>()
        .graph::<TooManyNodesGraph>();
    let err = check(&defs).expect_err("10,001 nodes must be refused by check");
    assert!(
        err.problems
            .iter()
            .any(|p| p.code == perennial::CheckProblemCode::GraphTooManyNodes),
        "expected GRAPH_TOO_MANY_NODES, got {err:?}"
    );
}
