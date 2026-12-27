//! Scenario CMP-05: catalog import, a deploy bug and its bulk repair.
//!
//! Two builds of one program, chosen by the worker environment variable `PERENNIAL_E2E_BUILD`:
//! - build `bug`: the durable function `normalize_item` raises for a sku that starts with `X`, and the graph builder
//!   `shard_index` builds two nodes with one id when the shard count is 3 (a graph that the engine refuses, so no node
//!   was made and no body ran);
//! - build `fixed`: fixed.
//!
//! Parents: graph `import_catalog` (a child durable `normalize_item` for each sku, a child graph `shard_index`, a
//! report task) and durable `rebuild_index` (starts the child graph `shard_index` and the child durable
//! `normalize_item` for one sku, and waits for both).

use std::convert::Infallible;
use std::sync::OnceLock;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, ChildAtParentEnd, DefinitionRef, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph,
    GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec, MatchKeyRequired, NoError,
    NodeValue, RunStop, Signal, StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, values_of,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only};
use crate::selection::{Build, Mode};

pub const BUILD_VARIABLE: &str = "PERENNIAL_E2E_BUILD";
pub const BUGGY_SHARD_COUNT: u32 = 3;
pub const BUGGY_SKU_PREFIX: char = 'X';
pub const ISOLATED_PROCESSES: u32 = 6;
pub const EXPLODE_SHARDS: u32 = 4;
/// The wait of `frontier` and its child for their signal: far above the scenario.
pub const FRONTIER_WINDOW: Duration = Duration::from_secs(10 * 60);
/// The signal that lets `frontier` go on to its escaping panic.
pub const FRONTIER: Signal<FrontierSignal, Infallible, MatchKeyRequired> =
    Signal::new("cmp05_frontier_signal", 2).match_key_required();
pub const CATALOG_ID: &str = "c1";
pub const REBUILD_ID: &str = "r1";

static BUG_IN_THIS_PROCESS: OnceLock<bool> = OnceLock::new();

/// True in a worker of build `bug`. Read once per process, as a deployed build is fixed for the life of its process.
pub fn bug_in_this_process() -> bool {
    *BUG_IN_THIS_PROCESS.get_or_init(|| {
        std::env::var(BUILD_VARIABLE)
            .map(|value| value == Build::Bug.name())
            .unwrap_or(false)
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontierSignal {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub catalog_id: String,
    pub skus: Vec<String>,
    pub shards: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rebuild {
    pub rebuild_id: String,
    pub sku: String,
    pub shards: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    pub sku: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Normalized {
    pub sku: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardIn {
    pub label: String,
    pub count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardTaskIn {
    pub label: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardPart {
    pub label: String,
    pub number: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectIn {
    pub label: String,
    pub parts: Vec<NodeValue<ShardPart>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sharded {
    pub label: String,
    pub parts: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportIn {
    pub catalog_id: String,
    pub items: Vec<NodeValue<Normalized>>,
    pub sharded: NodeValue<Sharded>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub catalog_id: String,
    pub items: Vec<Normalized>,
    pub sharded: Sharded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rebuilt {
    pub rebuild_id: String,
    pub sharded: Sharded,
    pub item: Normalized,
}

pub fn normalized_text(sku: &str) -> String {
    format!("normalized:{sku}")
}

async fn frontier_body(attempt: Attempt, value: Item) -> Result<Normalized, AttemptStop<NoError>> {
    start_only("frontier_step", &value.sku, &attempt).await;
    let gate = format!("frontier_step:{}", value.sku);
    let stop_requested = || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
    match ledger::wait_gate_or_stop(&gate, stop_requested).await {
        Ok(StoppableGateAnswer::Open) => {}
        Ok(StoppableGateAnswer::Stopped(_)) => {
            return Ok(Normalized {
                sku: value.sku,
                text: "stopped".to_owned(),
            });
        }
        Ok(StoppableGateAnswer::TimedOut(closed)) => {
            panic!(
                "frontier_step {}: gate {} never opened",
                value.sku, closed.gate
            )
        }
        Err(error) => panic!("frontier_step {}: the ledger failed: {error}", value.sku),
    }
    apply("frontier_step", &value.sku, &attempt).await;
    Ok(Normalized {
        text: normalized_text(&value.sku),
        sku: value.sku,
    })
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                NormalizeStep,
                name = "cmp05_normalize_step",
                input = Item,
                output = Normalized,
                body = "normalize",
                key = |input: &Item| input.sku.clone(),
                result = |input: Item| Normalized {
                    text: normalized_text(&input.sku),
                    sku: input.sku,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                ShardTask,
                name = "cmp05_shard",
                input = ShardTaskIn,
                output = ShardPart,
                body = "shard",
                key = |input: &ShardTaskIn| format!("{}:{}", input.label, input.number),
                result = |input: ShardTaskIn| ShardPart {
                    label: input.label,
                    number: input.number,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                CollectTask,
                name = "cmp05_collect",
                input = CollectIn,
                output = Sharded,
                body = "collect",
                key = |input: &CollectIn| input.label.clone(),
                result = |input: CollectIn| Sharded {
                    label: input.label,
                    parts: input
                        .parts
                        .into_iter()
                        .map(|part| part.into_inner().number)
                        .collect(),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );
            async_effect_task!(
                ReportTask,
                name = "cmp05_report",
                input = ReportIn,
                output = Report,
                body = "report",
                key = |input: &ReportIn| input.catalog_id.clone(),
                result = |input: ReportIn| Report {
                    catalog_id: input.catalog_id,
                    items: input.items.into_iter().map(NodeValue::into_inner).collect(),
                    sharded: input.sharded.into_inner(),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct NormalizeItem;

            #[perennial::workflow]
            impl DurableFunction for NormalizeItem {
                const NAME: &'static str = "cmp05_normalize_item";
                const VERSION: u16 = 1;
                type Input = Item;
                type Output = Normalized;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Item,
                ) -> Result<Normalized, RunStop<NoError>> {
                    if bug_in_this_process() && value.sku.starts_with(BUGGY_SKU_PREFIX) {
                        panic!("normalize_item {}: the bug of build 1", value.sku);
                    }
                    Ok(ctx.run_step(NormalizeStep::step_call(value)).await?)
                }
            }

            pub struct ShardIndex;

            #[perennial::workflow]
            impl Graph for ShardIndex {
                const NAME: &'static str = "cmp05_shard_index";
                const VERSION: u16 = 1;
                type Input = ShardIn;
                type Output = Sharded;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ShardIn {
                            label: "check".to_owned(),
                            count: 2,
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: ShardIn) -> GraphEnd<Sharded> {
                    let mut numbers: Vec<u32> = (0..value.count).collect();
                    if bug_in_this_process() && value.count == BUGGY_SHARD_COUNT {
                        let last = numbers.len() - 1;
                        numbers[last] = numbers[last - 1];
                    }
                    let shards: Vec<_> = numbers
                        .into_iter()
                        .map(|number| {
                            g.task(
                                format!("shard_{number}"),
                                ShardTask::node_call(ShardTaskIn {
                                    label: value.label.clone(),
                                    number,
                                }),
                            )
                        })
                        .collect();
                    let collect_input = CollectIn {
                        label: value.label,
                        parts: values_of(&shards),
                    };
                    let collect = g.task_after(
                        "collect",
                        CollectTask::node_call(collect_input),
                        AllOf::new().all_completed(&shards),
                    );
                    g.end(&collect, AllOf::new().completed(&collect))
                }
            }

            /// The builder of build `bug` panics for `EXPLODE_SHARDS` shards.
            pub struct ExplodeIndex;

            #[perennial::workflow]
            impl Graph for ExplodeIndex {
                const NAME: &'static str = "cmp05_explode_index";
                const VERSION: u16 = 1;
                type Input = ShardIn;
                type Output = Sharded;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ShardIn {
                            label: "check".to_owned(),
                            count: 2,
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: ShardIn) -> GraphEnd<Sharded> {
                    if bug_in_this_process() && value.count == EXPLODE_SHARDS {
                        panic!("explode_index: the bug of build 1");
                    }
                    let shards: Vec<_> = (0..value.count)
                        .map(|number| {
                            g.task(
                                format!("shard_{number}"),
                                ShardTask::node_call(ShardTaskIn {
                                    label: value.label.clone(),
                                    number,
                                }),
                            )
                        })
                        .collect();
                    let collect = g.task_after(
                        "collect",
                        CollectTask::node_call(CollectIn {
                            label: value.label,
                            parts: values_of(&shards),
                        }),
                        AllOf::new().all_completed(&shards),
                    );
                    g.end(&collect, AllOf::new().completed(&collect))
                }
            }

            /// The step stands at its gate until the test opens it or asks the attempt to stop.
            pub struct FrontierStep;

            #[perennial::task]
            impl Task for FrontierStep {
                const NAME: &'static str = "cmp05_frontier_step";
                type Input = Item;
                type Output = Normalized;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: Item,
                ) -> Result<Normalized, AttemptStop<NoError>> {
                    frontier_body(attempt, value).await
                }
            }

            pub struct FrontierKid;

            #[perennial::workflow]
            impl DurableFunction for FrontierKid {
                const NAME: &'static str = "cmp05_frontier_kid";
                const VERSION: u16 = 1;
                type Input = Item;
                type Output = Normalized;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(FRONTIER)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Item,
                ) -> Result<Normalized, RunStop<NoError>> {
                    let key = format!("kid:{}", value.sku);
                    match ctx
                        .wait(FRONTIER.arrival_matching(&key), FRONTIER_WINDOW)
                        .await
                    {
                        BoundedWaitAnswer::Member(_) => Ok(Normalized {
                            sku: value.sku,
                            text: "kid-done".to_owned(),
                        }),
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("frontier_kid {key}: no signal")
                        }
                    }
                }
            }

            pub struct Frontier;

            #[perennial::workflow]
            impl DurableFunction for Frontier {
                const NAME: &'static str = "cmp05_frontier";
                const VERSION: u16 = 1;
                type Input = Item;
                type Output = Normalized;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(FRONTIER)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Item,
                ) -> Result<Normalized, RunStop<NoError>> {
                    let _slow = ctx.start_step(FrontierStep::step_call(value.clone())).await;
                    let _kid = ctx
                        .start_child(
                            FrontierKid::child_call(value.clone()),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let _go = ctx
                        .wait(FRONTIER.arrival_matching(&value.sku), FRONTIER_WINDOW)
                        .await;
                    panic!("frontier {}: escaping panic", value.sku)
                }
            }

            pub struct ImportCatalog;

            #[perennial::workflow]
            impl Graph for ImportCatalog {
                const NAME: &'static str = "cmp05_import_catalog";
                const VERSION: u16 = 1;
                type Input = Catalog;
                type Output = Report;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Catalog {
                            catalog_id: "check".to_owned(),
                            skus: vec!["A1".to_owned()],
                            shards: 2,
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Catalog) -> GraphEnd<Report> {
                    let items: Vec<_> = value
                        .skus
                        .iter()
                        .map(|sku| {
                            g.child(
                                format!("n_{sku}"),
                                NormalizeItem::child_call(Item { sku: sku.clone() }),
                            )
                        })
                        .collect();
                    let shards = g.child(
                        "shards",
                        ShardIndex::child_call(ShardIn {
                            label: "import".to_owned(),
                            count: value.shards,
                        }),
                    );
                    let report_input = ReportIn {
                        catalog_id: value.catalog_id,
                        items: values_of(&items),
                        sharded: shards.value(),
                    };
                    let waits = AllOf::new().all_completed(&items).completed(&shards);
                    let report = g.task_after("report", ReportTask::node_call(report_input), waits);
                    g.end(&report, AllOf::new().completed(&report))
                }
            }

            pub struct RebuildIndex;

            #[perennial::workflow]
            impl DurableFunction for RebuildIndex {
                const NAME: &'static str = "cmp05_rebuild_index";
                const VERSION: u16 = 1;
                type Input = Rebuild;
                type Output = Rebuilt;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Rebuild,
                ) -> Result<Rebuilt, RunStop<NoError>> {
                    let shards = ctx
                        .start_child(
                            ShardIndex::child_call(ShardIn {
                                label: "rebuild".to_owned(),
                                count: value.shards,
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let item = ctx
                        .start_child(
                            NormalizeItem::child_call(Item { sku: value.sku }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let (sharded, normalized) = ctx.wait_all((shards, item)).await;
                    let sharded = sharded?;
                    let item = normalized?;
                    Ok(Rebuilt {
                        rebuild_id: value.rebuild_id,
                        sharded,
                        item,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<NormalizeStep>()
                    .task::<ShardTask>()
                    .task::<CollectTask>()
                    .task::<ReportTask>()
                    .durable_function::<NormalizeItem>()
                    .graph::<ShardIndex>()
                    .graph::<ImportCatalog>()
                    .durable_function::<RebuildIndex>()
                    .graph::<ExplodeIndex>()
                    .task::<FrontierStep>()
                    .durable_function::<FrontierKid>()
                    .durable_function::<Frontier>()
            }

            pub fn import_call(input: Catalog) -> GraphCall<Catalog, Report> {
                ImportCatalog::call(input)
            }

            pub fn rebuild_call(input: Rebuild) -> DurableFunctionCall<Rebuild, Rebuilt, NoError> {
                RebuildIndex::call(input)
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
        Mode::SharedThread => panic!("CMP-05 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("cmp05-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn import_call(mode: Mode, input: Catalog) -> GraphCall<Catalog, Report> {
    match mode {
        Mode::Isolated => isolated::import_call(input),
        Mode::SharedAsync => shared_async::import_call(input),
        Mode::SharedThread => panic!("CMP-05 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn rebuild_call(mode: Mode, input: Rebuild) -> DurableFunctionCall<Rebuild, Rebuilt, NoError> {
    match mode {
        Mode::Isolated => isolated::rebuild_call(input),
        Mode::SharedAsync => shared_async::rebuild_call(input),
        Mode::SharedThread => panic!("CMP-05 runs on async bodies (isolated and shared_async)"),
    }
}

pub type ImportRef = GraphRunRef<Catalog, Report>;
pub type RebuildRef = DurableRunRef<Rebuild, Rebuilt, NoError>;
pub type NormalizeRef = DurableRunRef<Item, Normalized, NoError>;
pub type ShardRef = GraphRunRef<ShardIn, Sharded>;
pub type NormalizeTaskRef = TaskRunRef<Item, Normalized, NoError>;
pub type ShardTaskRef = TaskRunRef<ShardTaskIn, ShardPart, NoError>;
pub type CollectTaskRef = TaskRunRef<CollectIn, Sharded, NoError>;
pub type ReportTaskRef = TaskRunRef<ReportIn, Report, NoError>;

pub fn import_ref(id: perennial::WorkflowRunId) -> ImportRef {
    isolated::ImportCatalog::ref_of(id)
}

pub fn rebuild_ref(id: perennial::WorkflowRunId) -> RebuildRef {
    isolated::RebuildIndex::ref_of(id)
}

pub fn normalize_ref(id: perennial::WorkflowRunId) -> NormalizeRef {
    isolated::NormalizeItem::ref_of(id)
}

pub fn shard_ref(id: perennial::WorkflowRunId) -> ShardRef {
    isolated::ShardIndex::ref_of(id)
}

pub fn normalize_definition() -> DefinitionRef<NormalizeRef> {
    isolated::NormalizeItem::definition()
}

pub fn shard_definition() -> DefinitionRef<ShardRef> {
    isolated::ShardIndex::definition()
}

pub fn normalize_step_ref(id: perennial::TaskRunId) -> NormalizeTaskRef {
    isolated::NormalizeStep::ref_of(id)
}

pub fn normalize_step_definition() -> DefinitionRef<NormalizeTaskRef> {
    isolated::NormalizeStep::definition()
}

pub fn shard_task_ref(id: perennial::TaskRunId) -> ShardTaskRef {
    isolated::ShardTask::ref_of(id)
}

pub fn shard_task_definition() -> DefinitionRef<ShardTaskRef> {
    isolated::ShardTask::definition()
}

pub fn collect_task_ref(id: perennial::TaskRunId) -> CollectTaskRef {
    isolated::CollectTask::ref_of(id)
}

pub fn collect_task_definition() -> DefinitionRef<CollectTaskRef> {
    isolated::CollectTask::definition()
}

pub fn report_task_ref(id: perennial::TaskRunId) -> ReportTaskRef {
    isolated::ReportTask::ref_of(id)
}

pub fn report_task_definition() -> DefinitionRef<ReportTaskRef> {
    isolated::ReportTask::definition()
}

pub type FrontierRef = DurableRunRef<Item, Normalized, NoError>;

pub fn explode_call(mode: Mode, input: ShardIn) -> GraphCall<ShardIn, Sharded> {
    match mode {
        Mode::Isolated => isolated::ExplodeIndex::call(input),
        Mode::SharedAsync => shared_async::ExplodeIndex::call(input),
        Mode::SharedThread => panic!("CMP-05 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn frontier_call(mode: Mode, input: Item) -> DurableFunctionCall<Item, Normalized, NoError> {
    match mode {
        Mode::Isolated => isolated::Frontier::call(input),
        Mode::SharedAsync => shared_async::Frontier::call(input),
        Mode::SharedThread => panic!("CMP-05 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn frontier_kid_ref(id: perennial::WorkflowRunId) -> FrontierRef {
    isolated::FrontierKid::ref_of(id)
}

pub fn frontier_step_ref(id: perennial::TaskRunId) -> NormalizeTaskRef {
    isolated::FrontierStep::ref_of(id)
}
