//! The walks over the graph runs, as a machine, and their tests.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;
use uuid::Uuid;

use super::graph_table::{graph_table, GraphEvent, GraphStart, GraphState, GraphWalk, Node, Row};
use super::graph_turn::GraphOfTheWalk;
use super::run_table::{Does, RunAnswer, RunEvent, RunState};
use super::run_world::{LimitOfTheWalk, RunSubject, RunWorld, WalkWorkflow};
use super::walk::{walk, Machine, Share};

pub(super) struct GraphSubject {
    node: Node,
    run: RunSubject,
}

pub(super) struct GraphMachine {
    world: RunWorld,
    walk: GraphWalk,
}

impl GraphMachine {
    pub(super) async fn new(walk: GraphWalk) -> Self {
        let world = RunWorld::new(LimitOfTheWalk::NoLimit).await;
        Self { world, walk }
    }

    async fn start_run(&self, GraphStart { node, start }: GraphStart) -> GraphSubject {
        let graph = match node {
            Node::SignalWait => GraphOfTheWalk::SignalWait,
            Node::Sleep => GraphOfTheWalk::Sleep,
            Node::Task => GraphOfTheWalk::Task,
        };
        self.world.reset_the_clock().await;
        let run = self
            .world
            .start_run(WalkWorkflow::Graph(graph), start)
            .await;
        GraphSubject { node, run }
    }

    async fn send_event(&self, subject: &mut GraphSubject, event: GraphEvent) -> RunAnswer {
        let event = match event {
            // The call has no meaning for a graph.
            GraphEvent::Turn => RunEvent::Turn(Does::Return),
            GraphEvent::OfARun(event) => event,
        };
        self.world.send_event(&mut subject.run, event).await
    }

    async fn read_state(&self, node: Node, run: Uuid) -> Result<GraphState, String> {
        Ok(match self.world.read_state(run).await? {
            RunState::Ended(end) => GraphState::Ended { node, end },
            RunState::Open(open) => GraphState::Open {
                node,
                stage: self.world.read_stage(run).await?,
                run: open,
            },
        })
    }
}

impl Machine for GraphMachine {
    type Start = GraphStart;
    type State = GraphState;
    type Event = GraphEvent;
    type Answer = RunAnswer;
    type Subject = GraphSubject;

    fn starts(&self) -> Vec<(GraphStart, GraphState)> {
        self.walk.starts()
    }

    fn events(&self) -> Vec<GraphEvent> {
        self.walk.events()
    }

    fn table(&self, state: GraphState, event: GraphEvent) -> Row {
        graph_table(state, event)
    }

    fn start(&self, start: GraphStart) -> BoxFuture<'_, GraphSubject> {
        Box::pin(self.start_run(start))
    }

    fn send<'a>(
        &'a self,
        subject: &'a mut GraphSubject,
        event: GraphEvent,
    ) -> BoxFuture<'a, RunAnswer> {
        Box::pin(self.send_event(subject, event))
    }

    fn state<'a>(&'a self, subject: &'a GraphSubject) -> BoxFuture<'a, Result<GraphState, String>> {
        Box::pin(self.read_state(subject.node, subject.run.run))
    }

    fn settle(&self, subject: GraphSubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.world.settle_run(subject.run))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.world.delete_open_work())
    }
}

/// Each walk is divided over this many databases, which run at the same time.
const SHARES: usize = 4;

async fn walk_share(kind: GraphWalk, index: usize) {
    let machine = GraphMachine::new(kind).await;
    let share = Share { index, of: SHARES };
    let report = walk(&machine, share).await;
    println!("{kind:?}, {share:?}: {} pairs", report.pairs);
    machine.world.teardown().await;
    report.expect_no_finding();
}

/// One test for each share of each walk.
macro_rules! shares_of_the_graph_walks {
    ($($name:ident: $kind:expr, $index:expr;)+) => {
        $(
            #[tokio::test]
            async fn $name() {
                walk_share($kind, $index).await;
            }
        )+
    };
}

shares_of_the_graph_walks! {
    every_pair_of_a_graph_run_is_as_its_table_says_share_1: GraphWalk::Commands, 0;
    every_pair_of_a_graph_run_is_as_its_table_says_share_2: GraphWalk::Commands, 1;
    every_pair_of_a_graph_run_is_as_its_table_says_share_3: GraphWalk::Commands, 2;
    every_pair_of_a_graph_run_is_as_its_table_says_share_4: GraphWalk::Commands, 3;
    every_pair_of_a_graph_with_a_parent_is_as_its_table_says_share_1: GraphWalk::Parent, 0;
    every_pair_of_a_graph_with_a_parent_is_as_its_table_says_share_2: GraphWalk::Parent, 1;
    every_pair_of_a_graph_with_a_parent_is_as_its_table_says_share_3: GraphWalk::Parent, 2;
    every_pair_of_a_graph_with_a_parent_is_as_its_table_says_share_4: GraphWalk::Parent, 3;
    every_pair_of_a_graph_with_a_deadline_is_as_its_table_says_share_1: GraphWalk::Deadline, 0;
    every_pair_of_a_graph_with_a_deadline_is_as_its_table_says_share_2: GraphWalk::Deadline, 1;
    every_pair_of_a_graph_with_a_deadline_is_as_its_table_says_share_3: GraphWalk::Deadline, 2;
    every_pair_of_a_graph_with_a_deadline_is_as_its_table_says_share_4: GraphWalk::Deadline, 3;
}
