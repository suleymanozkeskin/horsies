//! The task and the graph of the transaction-pooler live test.

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError,
    Retention, RunDeadline, Task, TaskSpec,
};

use crate::instance::DEFAULT_QUEUE;

pub struct DoubleTask;
#[perennial::task]
impl Task for DoubleTask {
    const NAME: &'static str = "e2e_pooler_double";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(20))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input * 2)
    }
}

pub struct DoubleGraph;
#[perennial::workflow]
impl Graph for DoubleGraph {
    const NAME: &'static str = "e2e_pooler_double_graph";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::After(Duration::from_secs(600)),
            1,
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<i64> {
        let only = g.task("only", DoubleTask::node_call(input));
        g.end(&only, AllOf::new().completed(&only))
    }
}
