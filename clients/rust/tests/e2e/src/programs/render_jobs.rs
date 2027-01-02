//! Scenario MOD-01: render jobs whose page body kills its own child process.
//!
//! The durable function `render_job` starts four `render_page` steps together and waits for all of them. The graph
//! `render_sheet` has three independent `render_node` nodes. Every body of one program runs on one seat kind (the mode
//! of the plan), so on a shared mode the pages and the nodes share one child process.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, IsolatedProcesses, NoError, Retry, RunStop, SharedAsyncProcesses,
    SharedThreadProcesses, StepError, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger;
use crate::liveness::{MAX_DRAIN_TIME, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, apply_blocking,
    effect_core, effect_core_blocking, start_only, start_only_blocking, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const KILL_GATE: &str = "render-kill";
pub const RELEASE_GATE: &str = "render-release";
pub const HELPER_FOLDER_VARIABLE: &str = "E2E_HELPER_FOLDER";
/// How long a helper process sleeps if nobody ends it: above the longest scenario run.
pub const HELPER_LIFETIME: Duration = Duration::from_secs(120);
pub const PAGES_PER_JOB: u32 = 4;
pub const KILLING_PAGE: u32 = 3;
pub const NODES_PER_SHEET: u32 = 3;
/// Seats of the one shared child process of each kind: four pages, three nodes and the wake-ups of both runs.
pub const SEATS_PER_SHARED_PROCESS: u32 = 12;
/// Isolated child processes: the seven bodies of the retries run alone at the same time.
pub const ISOLATED_PROCESSES: u32 = 10;
pub const RENDER_RETRY_ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenderIn {
    pub job: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rendered {
    pub job: String,
    pub pages: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SheetIn {
    pub job: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageIn {
    pub job: String,
    pub page: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page {
    pub job: String,
    pub page: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIn {
    pub job: String,
    pub node: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeDone {
    pub job: String,
    pub node: u32,
}

pub fn page_key(job: &str, page: u32) -> String {
    format!("{job}:{page}")
}

pub fn node_key(job: &str, node: u32) -> String {
    format!("{job}:n{node}")
}

fn loss_retry() -> Retry<NoError> {
    Retry::fixed(RENDER_RETRY_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

/// Fork a helper that holds the descriptors of this process and sleeps, write a marker file to the helper folder, then
/// kill this process with SIGKILL. The file is named by the helper's pid and holds the pid of this process and the
/// database time of the kill, one per line. Never returns.
fn fork_helper_then_die() -> ! {
    let folder = std::env::var(HELPER_FOLDER_VARIABLE).expect("the helper folder variable");
    // SAFETY: fork creates the helper process; the helper calls only libc functions and exits.
    let helper = unsafe { libc::fork() };
    if helper < 0 {
        panic!("fork of the helper: {}", std::io::Error::last_os_error());
    }
    if helper == 0 {
        let mut remaining = u32::try_from(HELPER_LIFETIME.as_secs())
            .expect("the helper lifetime fits a c_uint")
            as libc::c_uint;
        while remaining > 0 {
            // SAFETY: sleep is async-signal-safe, so the forked child of a process with threads may
            // call it; it takes an integer.
            remaining = unsafe { libc::sleep(remaining) };
        }
        // SAFETY: _exit is async-signal-safe; it ends the helper and runs no handler of the parent.
        unsafe { libc::_exit(0) };
    }
    let pid = libc::pid_t::try_from(std::process::id()).expect("a process id fits pid_t");
    let marker = std::path::Path::new(&folder).join(helper.to_string());
    let killed_at = ledger::database_time_blocking().expect("the database time of the kill");
    std::fs::write(&marker, format!("{pid}\n{}", killed_at.to_rfc3339()))
        .expect("write the helper marker");
    // SAFETY: kill with integer arguments; it ends this process.
    let _result = unsafe { libc::kill(pid, libc::SIGKILL) };
    loop {
        // SAFETY: pause takes no argument; it waits for the signal that ends the process.
        let _paused = unsafe { libc::pause() };
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct RenderPage;

            #[perennial::task]
            impl Task for RenderPage {
                const NAME: &'static str = "mod01_render_page";
                type Input = PageIn;
                type Output = Page;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: PageIn,
                ) -> Result<Page, AttemptStop<NoError>> {
                    let key = page_key(&value.job, value.page);
                    start_only("page", &key, &attempt).await;
                    if value.page == KILLING_PAGE && attempt.number() == 1 {
                        wait_at_gate("page", &key, KILL_GATE).await;
                        fork_helper_then_die();
                    }
                    wait_at_gate("page", &key, RELEASE_GATE).await;
                    apply("page", &key, &attempt).await;
                    Ok(Page {
                        job: value.job,
                        page: value.page,
                    })
                }
            }

            pub struct RenderNode;

            #[perennial::task]
            impl Task for RenderNode {
                const NAME: &'static str = "mod01_render_node";
                type Input = NodeIn;
                type Output = NodeDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: NodeIn,
                ) -> Result<NodeDone, AttemptStop<NoError>> {
                    let key = node_key(&value.job, value.node);
                    effect_core("node", &key, &attempt, Some(RELEASE_GATE)).await;
                    Ok(NodeDone {
                        job: value.job,
                        node: value.node,
                    })
                }
            }

            pub struct RenderJob;

            #[perennial::workflow]
            impl DurableFunction for RenderJob {
                const NAME: &'static str = "mod01_render_job";
                const VERSION: u16 = 1;
                type Input = RenderIn;
                type Output = Rendered;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: RenderIn,
                ) -> Result<Rendered, RunStop<NoError>> {
                    let mut pending = Vec::new();
                    for page in 1..=PAGES_PER_JOB {
                        pending.push(
                            ctx.start_step(RenderPage::step_call(PageIn {
                                job: value.job.clone(),
                                page,
                            }))
                            .await,
                        );
                    }
                    let outcomes = ctx.wait_all_list(pending).await;
                    let mut pages = Vec::new();
                    for outcome in outcomes {
                        match outcome {
                            Ok(page) => pages.push(page.page),
                            Err(StepError::Failed(never)) => match never {},
                            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                        }
                    }
                    Ok(Rendered {
                        job: value.job,
                        pages,
                    })
                }
            }

            pub struct RenderSheet;

            #[perennial::workflow]
            impl Graph for RenderSheet {
                const NAME: &'static str = "mod01_render_sheet";
                const VERSION: u16 = 1;
                type Input = SheetIn;
                type Output = NodeDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        SheetIn {
                            job: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: SheetIn) -> GraphEnd<NodeDone> {
                    let nodes: Vec<_> = (1..=NODES_PER_SHEET)
                        .map(|node| {
                            g.task(
                                format!("node_{node}"),
                                RenderNode::node_call(NodeIn {
                                    job: value.job.clone(),
                                    node,
                                }),
                            )
                        })
                        .collect();
                    let output = nodes.last().expect("three nodes");
                    g.end(output, AllOf::new().all_completed(&nodes))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<RenderPage>()
                    .task::<RenderNode>()
                    .durable_function::<RenderJob>()
                    .graph::<RenderSheet>()
            }

            pub fn render_job_call(
                input: RenderIn,
            ) -> DurableFunctionCall<RenderIn, Rendered, NoError> {
                RenderJob::call(input)
            }

            pub fn render_sheet_call(input: SheetIn) -> GraphCall<SheetIn, NodeDone> {
                RenderSheet::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct RenderPage;

    #[perennial::task]
    impl BlockingTask for RenderPage {
        const NAME: &'static str = "mod01_render_page";
        type Input = PageIn;
        type Output = Page;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
        }

        fn run(attempt: blocking::Attempt, value: PageIn) -> Result<Page, AttemptStop<NoError>> {
            let key = page_key(&value.job, value.page);
            start_only_blocking("page", &key, &attempt);
            if value.page == KILLING_PAGE && attempt.number() == 1 {
                wait_at_gate_blocking("page", &key, KILL_GATE);
                fork_helper_then_die();
            }
            wait_at_gate_blocking("page", &key, RELEASE_GATE);
            apply_blocking("page", &key, &attempt);
            Ok(Page {
                job: value.job,
                page: value.page,
            })
        }
    }

    pub struct RenderNode;

    #[perennial::task]
    impl BlockingTask for RenderNode {
        const NAME: &'static str = "mod01_render_node";
        type Input = NodeIn;
        type Output = NodeDone;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
        }

        fn run(
            attempt: blocking::Attempt,
            value: NodeIn,
        ) -> Result<NodeDone, AttemptStop<NoError>> {
            let key = node_key(&value.job, value.node);
            effect_core_blocking("node", &key, &attempt, Some(RELEASE_GATE));
            Ok(NodeDone {
                job: value.job,
                node: value.node,
            })
        }
    }

    pub struct RenderJob;

    #[perennial::workflow]
    impl BlockingDurableFunction for RenderJob {
        const NAME: &'static str = "mod01_render_job";
        const VERSION: u16 = 1;
        type Input = RenderIn;
        type Output = Rendered;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: RenderIn,
        ) -> Result<Rendered, RunStop<NoError>> {
            let mut pending = Vec::new();
            for page in 1..=PAGES_PER_JOB {
                pending.push(ctx.start_step(RenderPage::step_call(PageIn {
                    job: value.job.clone(),
                    page,
                })));
            }
            let outcomes = ctx.wait_all_list(pending);
            let mut pages = Vec::new();
            for outcome in outcomes {
                match outcome {
                    Ok(page) => pages.push(page.page),
                    Err(StepError::Failed(never)) => match never {},
                    Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
                }
            }
            Ok(Rendered {
                job: value.job,
                pages,
            })
        }
    }

    pub struct RenderSheet;

    #[perennial::workflow]
    impl Graph for RenderSheet {
        const NAME: &'static str = "mod01_render_sheet";
        const VERSION: u16 = 1;
        type Input = SheetIn;
        type Output = NodeDone;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                SheetIn {
                    job: "check".to_owned(),
                },
            )
        }

        fn build(g: &mut GraphBuilder, value: SheetIn) -> GraphEnd<NodeDone> {
            let nodes: Vec<_> = (1..=NODES_PER_SHEET)
                .map(|node| {
                    g.task(
                        format!("node_{node}"),
                        RenderNode::node_call(NodeIn {
                            job: value.job.clone(),
                            node,
                        }),
                    )
                })
                .collect();
            let output = nodes.last().expect("three nodes");
            g.end(output, AllOf::new().all_completed(&nodes))
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<RenderPage>()
            .blocking_task::<RenderNode>()
            .blocking_durable_function::<RenderJob>()
            .graph::<RenderSheet>()
    }

    pub fn render_job_call(input: RenderIn) -> DurableFunctionCall<RenderIn, Rendered, NoError> {
        RenderJob::call(input)
    }

    pub fn render_sheet_call(input: SheetIn) -> GraphCall<SheetIn, NodeDone> {
        RenderSheet::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    scenario_liveness(
        Worker::new(format!("mod01-{}", mode.name()))
            .isolated(IsolatedProcesses::new(ISOLATED_PROCESSES))
            .shared_async(SharedAsyncProcesses::new(shared_spec(
                1,
                SEATS_PER_SHARED_PROCESS,
                MAX_DRAIN_TIME,
            )))
            .shared_thread(SharedThreadProcesses::new(shared_spec(
                1,
                SEATS_PER_SHARED_PROCESS,
                MAX_DRAIN_TIME,
            )))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

pub fn render_job_call(
    mode: Mode,
    input: RenderIn,
) -> DurableFunctionCall<RenderIn, Rendered, NoError> {
    match mode {
        Mode::Isolated => isolated::render_job_call(input),
        Mode::SharedAsync => shared_async::render_job_call(input),
        Mode::SharedThread => shared_thread::render_job_call(input),
    }
}

pub fn render_sheet_call(mode: Mode, input: SheetIn) -> GraphCall<SheetIn, NodeDone> {
    match mode {
        Mode::Isolated => isolated::render_sheet_call(input),
        Mode::SharedAsync => shared_async::render_sheet_call(input),
        Mode::SharedThread => shared_thread::render_sheet_call(input),
    }
}

pub type RenderJobRef = DurableRunRef<RenderIn, Rendered, NoError>;
pub type RenderSheetRef = GraphRunRef<SheetIn, NodeDone>;
pub type RenderPageRef = TaskRunRef<PageIn, Page, NoError>;
pub type RenderNodeRef = TaskRunRef<NodeIn, NodeDone, NoError>;

pub fn render_job_ref(id: perennial::WorkflowRunId) -> RenderJobRef {
    isolated::RenderJob::ref_of(id)
}

pub fn render_sheet_ref(id: perennial::WorkflowRunId) -> RenderSheetRef {
    isolated::RenderSheet::ref_of(id)
}

pub fn render_page_ref(id: perennial::TaskRunId) -> RenderPageRef {
    isolated::RenderPage::ref_of(id)
}

pub fn render_node_ref(id: perennial::TaskRunId) -> RenderNodeRef {
    isolated::RenderNode::ref_of(id)
}
