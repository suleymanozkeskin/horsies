//! Scenario MIX-02: the nightly ledger graph across the three seat kinds.
//!
//! The graph `close_books` (wake-ups on isolated seats) has three nodes that start together and each stand at their
//! gate: `extract` (isolated child), `transform` (shared async seat) and `load` (a blocking body on a thread seat).
//! `reconcile` (isolated) waits for all three and reads their values. The first attempt of `transform` blocks the
//! shared event loop when the input asks for it (the blocked-loop event).

use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, BuiltInCode, Definitions,
    Execution, Graph, GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError,
    NodeValue, Retry, Task, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const EXTRACT_GATE: &str = "extract";
pub const TRANSFORM_GATE: &str = "transform";
pub const LOAD_GATE: &str = "load";
pub const ROWS_EXTRACTED: u32 = 120;
pub const ROWS_DROPPED: u32 = 8;
pub const ROWS_LOADED_PER_ROW: u32 = 1;
pub const ISOLATED_PROCESSES: u32 = 3;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Books {
    pub period: String,
    pub block_seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtractIn {
    pub period: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Extracted {
    pub period: String,
    pub rows: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransformIn {
    pub period: String,
    pub block_seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transformed {
    pub period: String,
    pub rows_dropped: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadIn {
    pub period: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Loaded {
    pub period: String,
    pub per_row: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileIn {
    pub period: String,
    pub extracted: NodeValue<Extracted>,
    pub transformed: NodeValue<Transformed>,
    pub loaded: NodeValue<Loaded>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Closed {
    pub period: String,
    pub rows_kept: u32,
}

fn gated_retry() -> Retry<NoError> {
    Retry::fixed(ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn transform_retry() -> Retry<NoError> {
    Retry::fixed(ATTEMPTS, RETRY_DELAY).on_built_in(&[
        BuiltInCode::TaskBlockedEventLoop,
        BuiltInCode::AttemptLostWithWorker,
        BuiltInCode::AttemptCrashedItsChildProcess,
        BuiltInCode::AttemptLostWithSharedChildProcess,
        BuiltInCode::AttemptLostWhenReusedChildProcessDied,
        BuiltInCode::AttemptLostAtWorkerShutdown,
        BuiltInCode::AttemptLostSeatLeaseExpired,
        BuiltInCode::AttemptLostSeatDefect,
        BuiltInCode::AttemptLostSeatStartTimedOut,
        BuiltInCode::AttemptLostSeatStartFailed,
        BuiltInCode::AttemptLostBeforeBodyStart,
        BuiltInCode::AttemptLostAsChildProcessEnded,
        BuiltInCode::NeighbourBlockedLoop,
        BuiltInCode::NeighbourStuck,
    ])
}

async_effect_task!(
    ExtractLedger,
    name = "mix02_extract_ledger",
    input = ExtractIn,
    output = Extracted,
    body = "extract",
    key = |input: &ExtractIn| input.period.clone(),
    result = |input: ExtractIn| Extracted {
        period: input.period,
        rows: ROWS_EXTRACTED,
    },
    gate = Some(EXTRACT_GATE),
    spec = TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(gated_retry()),
);

pub struct TransformEntries;
#[perennial::task]
impl Task for TransformEntries {
    const NAME: &'static str = "mix02_transform_entries";
    type Input = TransformIn;
    type Output = Transformed;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(transform_retry())
    }

    async fn run(
        attempt: Attempt,
        input: TransformIn,
    ) -> Result<Transformed, AttemptStop<NoError>> {
        start_only("transform", &input.period, &attempt).await;
        if attempt.number() == 1 && input.block_seconds > 0.0 {
            std::thread::sleep(Duration::from_secs_f64(input.block_seconds));
        }
        wait_at_gate("transform", &input.period, TRANSFORM_GATE).await;
        apply("transform", &input.period, &attempt).await;
        Ok(Transformed {
            period: input.period,
            rows_dropped: ROWS_DROPPED,
        })
    }
}

blocking_effect_task!(
    LoadWarehouse,
    name = "mix02_load_warehouse",
    input = LoadIn,
    output = Loaded,
    body = "load",
    key = |input: &LoadIn| input.period.clone(),
    result = |input: LoadIn| Loaded {
        period: input.period,
        per_row: ROWS_LOADED_PER_ROW,
    },
    gate = Some(LOAD_GATE),
    spec = BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(gated_retry()),
);

pub struct ReconcileBooks;
#[perennial::task]
impl Task for ReconcileBooks {
    const NAME: &'static str = "mix02_reconcile_books";
    type Input = ReconcileIn;
    type Output = Closed;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: ReconcileIn) -> Result<Closed, AttemptStop<NoError>> {
        start_only("reconcile", &input.period, &attempt).await;
        apply("reconcile", &input.period, &attempt).await;
        let extracted = input.extracted.into_inner();
        let transformed = input.transformed.into_inner();
        let loaded = input.loaded.into_inner();
        Ok(Closed {
            period: input.period,
            rows_kept: (extracted.rows - transformed.rows_dropped) * loaded.per_row,
        })
    }
}

pub struct CloseBooks;
#[perennial::workflow]
impl Graph for CloseBooks {
    const NAME: &'static str = "mix02_close_books";
    const VERSION: u16 = 1;
    type Input = Books;
    type Output = Closed;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            WORKFLOW_DEADLINE,
            Books {
                period: "check".to_owned(),
                block_seconds: 0.0,
            },
        )
    }

    fn build(g: &mut GraphBuilder, books: Books) -> GraphEnd<Closed> {
        let extract = g.task(
            "extract",
            ExtractLedger::node_call(ExtractIn {
                period: books.period.clone(),
            }),
        );
        let transform = g.task(
            "transform",
            TransformEntries::node_call(TransformIn {
                period: books.period.clone(),
                block_seconds: books.block_seconds,
            }),
        );
        let load = g.task(
            "load",
            LoadWarehouse::node_call(LoadIn {
                period: books.period.clone(),
            }),
        );
        let reconcile = g.task_after(
            "reconcile",
            ReconcileBooks::node_call(ReconcileIn {
                period: books.period.clone(),
                extracted: extract.value(),
                transformed: transform.value(),
                loaded: load.value(),
            }),
            AllOf::new()
                .completed(&extract)
                .completed(&transform)
                .completed(&load),
        );
        g.end(&reconcile, AllOf::new().completed(&reconcile))
    }
}

pub fn definitions(_mode: Mode) -> Definitions {
    Definitions::new()
        .task::<ExtractLedger>()
        .task::<TransformEntries>()
        .blocking_task::<LoadWarehouse>()
        .task::<ReconcileBooks>()
        .graph::<CloseBooks>()
}

pub fn worker(_mode: Mode) -> Worker {
    mixed_worker_seats("mix02", ISOLATED_PROCESSES, SEATS_PER_SHARED_PROCESS)
}

pub fn close_books_call(input: Books) -> GraphCall<Books, Closed> {
    CloseBooks::call(input)
}

pub type CloseBooksRef = GraphRunRef<Books, Closed>;
pub type ExtractRef = TaskRunRef<ExtractIn, Extracted, NoError>;
pub type TransformRef = TaskRunRef<TransformIn, Transformed, NoError>;
pub type LoadRef = TaskRunRef<LoadIn, Loaded, NoError>;
pub type ReconcileRef = TaskRunRef<ReconcileIn, Closed, NoError>;

pub fn close_books_ref(id: perennial::WorkflowRunId) -> CloseBooksRef {
    CloseBooks::ref_of(id)
}

pub fn extract_ref(id: perennial::TaskRunId) -> ExtractRef {
    ExtractLedger::ref_of(id)
}

pub fn transform_ref(id: perennial::TaskRunId) -> TransformRef {
    TransformEntries::ref_of(id)
}

pub fn load_ref(id: perennial::TaskRunId) -> LoadRef {
    LoadWarehouse::ref_of(id)
}

pub fn reconcile_ref(id: perennial::TaskRunId) -> ReconcileRef {
    ReconcileBooks::ref_of(id)
}
