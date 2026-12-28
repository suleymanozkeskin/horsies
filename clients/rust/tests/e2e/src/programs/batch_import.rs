//! Scenario FLT-04: a durable batch import with six queued steps at the gate `import`.

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, NoError, Retry, RunStop, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, effect_core,
};
use crate::selection::Mode;

pub const IMPORT_GATE: &str = "import";
pub const BATCH_ID: &str = "flt04-b1";
pub const ITEMS: [&str; 6] = ["i1", "i2", "i3", "i4", "i5", "i6"];
pub const IMPORT_ATTEMPTS: u32 = 2;
pub const ISOLATED_PROCESSES: u32 = 8;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const WORKFLOW_DEADLINE_SECS: u64 = 15 * 60;

pub fn item_key(item: &str) -> String {
    format!("{BATCH_ID}:{item}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchIn {
    pub batch_id: String,
    pub items: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportIn {
    pub key: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Imported {
    pub key: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Batched {
    pub count: usize,
}

fn import_retry() -> Retry<NoError> {
    Retry::fixed(IMPORT_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct ImportItem;
            #[perennial::task]
            impl Task for ImportItem {
                const NAME: &'static str = "flt04_import_item";
                type Input = ImportIn;
                type Output = Imported;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(import_retry())
                }

                async fn run(
                    attempt: Attempt,
                    input: ImportIn,
                ) -> Result<Imported, AttemptStop<NoError>> {
                    effect_core("import", &input.key, &attempt, Some(IMPORT_GATE)).await;
                    Ok(Imported { key: input.key })
                }
            }

            pub struct BatchImport;
            #[perennial::workflow]
            impl DurableFunction for BatchImport {
                const NAME: &'static str = "flt04_batch_import";
                const VERSION: u16 = 1;
                type Input = BatchIn;
                type Output = Batched;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: BatchIn,
                ) -> Result<Batched, RunStop<NoError>> {
                    let count = input.items.len();
                    let mut pending = Vec::new();
                    for item in &input.items {
                        pending.push(
                            ctx.start_step(ImportItem::step_call(ImportIn {
                                key: format!("{}:{item}", input.batch_id),
                            }))
                            .await,
                        );
                    }
                    let outcomes = ctx.wait_all_list(pending).await;
                    for outcome in outcomes {
                        if let Err(failure) = outcome {
                            return Err(failure.into());
                        }
                    }
                    Ok(Batched { count })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<ImportItem>()
                    .durable_function::<BatchImport>()
            }
            pub fn batch_import_call(
                input: BatchIn,
            ) -> DurableFunctionCall<BatchIn, Batched, NoError> {
                BatchImport::call(input)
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
        Mode::SharedThread => panic!("FLT-04 runs on isolated and shared async seats"),
    }
}
pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("flt04-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}
pub fn batch_import_call(
    mode: Mode,
    input: BatchIn,
) -> DurableFunctionCall<BatchIn, Batched, NoError> {
    match mode {
        Mode::Isolated => isolated::batch_import_call(input),
        Mode::SharedAsync => shared_async::batch_import_call(input),
        Mode::SharedThread => panic!("FLT-04 runs on isolated and shared async seats"),
    }
}

pub type BatchImportRef = DurableRunRef<BatchIn, Batched, NoError>;
pub type ImportTaskRef = TaskRunRef<ImportIn, Imported, NoError>;
pub fn batch_import_ref(id: perennial::WorkflowRunId) -> BatchImportRef {
    isolated::BatchImport::ref_of(id)
}
pub fn import_task_ref(id: perennial::TaskRunId) -> ImportTaskRef {
    isolated::ImportItem::ref_of(id)
}
