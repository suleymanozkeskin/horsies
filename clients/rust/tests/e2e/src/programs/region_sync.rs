//! Scenario FLT-03: region sync, a composed program that lives through database outages.
//!
//! Graph `region_sync` has three nodes that start together:
//! - `root_sync`: a task step `sync` (key `root`);
//! - `g_child`: a child graph `leaf_graph` whose one node runs the step `sync` (key `g-leaf`): graph > graph;
//! - `d_child`: a child durable function `region_durable` (graph > durable). It starts the step `sync` (key
//!   `region-a`), a child durable function `leaf_durable` (key `d-leaf`: durable > durable) and a child graph
//!   `leaf_graph` (key `g-in-d`: durable > graph), waits for the three, and then runs the step `sync` once more (key
//!   `region-b`).

use perennial::{
    AllOf, Attempt, AttemptStop, ChildAtParentEnd, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError, Retry, RunStop, Task, TaskRunRef,
    TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::{mixed_worker_seats, wait_gate_through_outages};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, start_only,
};
use crate::selection::Mode;

pub const SYNC_GATE: &str = "sync";
pub const ISOLATED_PROCESSES: u32 = 6;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const SYNC_ATTEMPTS: u32 = 2;
pub const ROOT_KEY: &str = "root";
pub const GRAPH_LEAF_KEY: &str = "g-leaf";
pub const REGION_A_KEY: &str = "region-a";
pub const DURABLE_LEAF_KEY: &str = "d-leaf";
pub const GRAPH_IN_DURABLE_KEY: &str = "g-in-d";
pub const REGION_B_KEY: &str = "region-b";
pub const STEP_KEYS: [&str; 6] = [
    ROOT_KEY,
    GRAPH_LEAF_KEY,
    REGION_A_KEY,
    DURABLE_LEAF_KEY,
    GRAPH_IN_DURABLE_KEY,
    REGION_B_KEY,
];
pub const FIRST_WAVE_KEYS: [&str; 5] = [
    ROOT_KEY,
    GRAPH_LEAF_KEY,
    REGION_A_KEY,
    DURABLE_LEAF_KEY,
    GRAPH_IN_DURABLE_KEY,
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionIn {
    pub region_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncIn {
    pub key: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Synced {
    pub key: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionDone {
    pub region_id: String,
    pub keys: Vec<String>,
}

fn sync_retry() -> Retry<NoError> {
    Retry::fixed(SYNC_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Sync;
            #[perennial::task]
            impl Task for Sync {
                const NAME: &'static str = "flt03_sync";
                type Input = SyncIn;
                type Output = Synced;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(sync_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: SyncIn,
                ) -> Result<Synced, AttemptStop<NoError>> {
                    start_only("sync", &input.key, &attempt).await;
                    match wait_gate_through_outages(SYNC_GATE).await {
                        None => {}
                        Some(closed) => panic!(
                            "sync {}: the gate {} was never opened",
                            input.key, closed.gate
                        ),
                    }
                    apply("sync", &input.key, &attempt).await;
                    Ok(Synced { key: input.key })
                }
            }

            pub struct LeafGraph;
            #[perennial::workflow]
            impl Graph for LeafGraph {
                const NAME: &'static str = "flt03_leaf_graph";
                const VERSION: u16 = 1;
                type Input = SyncIn;
                type Output = Synced;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        SyncIn {
                            key: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: SyncIn) -> GraphEnd<Synced> {
                    let node = g.task("sync", Sync::node_call(input));
                    g.end(&node, AllOf::new().completed(&node))
                }
            }

            pub struct LeafDurable;
            #[perennial::workflow]
            impl DurableFunction for LeafDurable {
                const NAME: &'static str = "flt03_leaf_durable";
                const VERSION: u16 = 1;
                type Input = SyncIn;
                type Output = Synced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: SyncIn,
                ) -> Result<Synced, RunStop<NoError>> {
                    match ctx.run_step(Sync::step_call(input)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct RegionDurable;
            #[perennial::workflow]
            impl DurableFunction for RegionDurable {
                const NAME: &'static str = "flt03_region_durable";
                const VERSION: u16 = 1;
                type Input = RegionIn;
                type Output = RegionDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: RegionIn,
                ) -> Result<RegionDone, RunStop<NoError>> {
                    let step = ctx
                        .start_step(Sync::step_call(SyncIn {
                            key: REGION_A_KEY.to_owned(),
                        }))
                        .await;
                    let durable_child = ctx
                        .start_child(
                            LeafDurable::child_call(SyncIn {
                                key: DURABLE_LEAF_KEY.to_owned(),
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let graph_child = ctx
                        .start_child(
                            LeafGraph::child_call(SyncIn {
                                key: GRAPH_IN_DURABLE_KEY.to_owned(),
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    match ctx.wait_all((step, durable_child, graph_child)).await {
                        (Ok(first), Ok(second), Ok(third)) => {
                            match ctx
                                .run_step(Sync::step_call(SyncIn {
                                    key: REGION_B_KEY.to_owned(),
                                }))
                                .await
                            {
                                Ok(last) => Ok(RegionDone {
                                    region_id: input.region_id,
                                    keys: vec![first.key, second.key, third.key, last.key],
                                }),
                                Err(failure) => Err(failure.into()),
                            }
                        }
                        (Err(failure), _, _) => Err(failure.into()),
                        (_, Err(failure), _) => Err(failure.into()),
                        (_, _, Err(failure)) => Err(failure.into()),
                    }
                }
            }

            pub struct RegionSync;
            #[perennial::workflow]
            impl Graph for RegionSync {
                const NAME: &'static str = "flt03_region_sync";
                const VERSION: u16 = 1;
                type Input = RegionIn;
                type Output = RegionDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        RegionIn {
                            region_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: RegionIn) -> GraphEnd<RegionDone> {
                    let root = g.task(
                        "root_sync",
                        Sync::node_call(SyncIn {
                            key: ROOT_KEY.to_owned(),
                        }),
                    );
                    let graph_child = g.child(
                        "g_child",
                        LeafGraph::child_call(SyncIn {
                            key: GRAPH_LEAF_KEY.to_owned(),
                        }),
                    );
                    let durable_child = g.child("d_child", RegionDurable::child_call(input));
                    g.end(
                        &durable_child,
                        AllOf::new()
                            .completed(&root)
                            .completed(&graph_child)
                            .completed(&durable_child),
                    )
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Sync>()
                    .graph::<RegionSync>()
                    .graph::<LeafGraph>()
                    .durable_function::<LeafDurable>()
                    .durable_function::<RegionDurable>()
            }

            pub fn region_sync_call(input: RegionIn) -> GraphCall<RegionIn, RegionDone> {
                RegionSync::call(input)
            }
            pub fn leaf_graph_call(input: SyncIn) -> GraphCall<SyncIn, Synced> {
                LeafGraph::call(input)
            }
            pub fn leaf_durable_call(
                input: SyncIn,
            ) -> DurableFunctionCall<SyncIn, Synced, NoError> {
                LeafDurable::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("FLT-03 runs on async bodies (isolated and shared_async)"),
    }
}
pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("flt03-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}
pub fn region_sync_call(mode: Mode, input: RegionIn) -> GraphCall<RegionIn, RegionDone> {
    match mode {
        Mode::Isolated => isolated::region_sync_call(input),
        Mode::SharedAsync => shared_async::region_sync_call(input),
        Mode::SharedThread => panic!("FLT-03 runs on async bodies (isolated and shared_async)"),
    }
}
pub fn leaf_graph_call(mode: Mode, input: SyncIn) -> GraphCall<SyncIn, Synced> {
    match mode {
        Mode::Isolated => isolated::leaf_graph_call(input),
        Mode::SharedAsync => shared_async::leaf_graph_call(input),
        Mode::SharedThread => panic!("FLT-03 runs on async bodies (isolated and shared_async)"),
    }
}
pub fn leaf_durable_call(
    mode: Mode,
    input: SyncIn,
) -> DurableFunctionCall<SyncIn, Synced, NoError> {
    match mode {
        Mode::Isolated => isolated::leaf_durable_call(input),
        Mode::SharedAsync => shared_async::leaf_durable_call(input),
        Mode::SharedThread => panic!("FLT-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub type RegionSyncRef = GraphRunRef<RegionIn, RegionDone>;
pub type LeafGraphRef = GraphRunRef<SyncIn, Synced>;
pub type LeafDurableRef = DurableRunRef<SyncIn, Synced, NoError>;
pub type RegionDurableRef = DurableRunRef<RegionIn, RegionDone, NoError>;
pub type SyncTaskRef = TaskRunRef<SyncIn, Synced, NoError>;

pub fn region_sync_ref(id: perennial::WorkflowRunId) -> RegionSyncRef {
    isolated::RegionSync::ref_of(id)
}
pub fn leaf_graph_ref(id: perennial::WorkflowRunId) -> LeafGraphRef {
    isolated::LeafGraph::ref_of(id)
}
pub fn leaf_durable_ref(id: perennial::WorkflowRunId) -> LeafDurableRef {
    isolated::LeafDurable::ref_of(id)
}
pub fn region_durable_ref(id: perennial::WorkflowRunId) -> RegionDurableRef {
    isolated::RegionDurable::ref_of(id)
}
pub fn sync_ref(id: perennial::TaskRunId) -> SyncTaskRef {
    isolated::Sync::ref_of(id)
}
pub fn sync_definition() -> perennial::DefinitionRef<SyncTaskRef> {
    isolated::Sync::definition()
}
pub fn leaf_graph_definition() -> perennial::DefinitionRef<LeafGraphRef> {
    isolated::LeafGraph::definition()
}
pub fn region_durable_definition() -> perennial::DefinitionRef<RegionDurableRef> {
    isolated::RegionDurable::definition()
}
