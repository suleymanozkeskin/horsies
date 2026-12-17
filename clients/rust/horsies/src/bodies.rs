//! The adapters from the typed definitions to the core host traits: the stored value type checks, the graph builder,
//! the value codec and the child start hook.
//!
//! The registered bodies of tasks, database steps and durable functions (`async_task_body`, `blocking_task_body`,
//! `database_step_body`, `blocking_database_step_body`, `async_durable_body`, `blocking_durable_body`) read the
//! attempt and the workflow context, so they are written with `context.rs`; their signatures are the ones that
//! `Definitions` registers.

use std::marker::PhantomData;
use std::sync::Arc;

use horsies_core::check::CheckText;
use horsies_core::host::{
    AppCodec, ChildHookFailure, ChildStartHook, DatabaseStepBody, DurableBody, GraphBuildContext, GraphBuildFuture,
    GraphBuilder, NamedChildStartHook, RegisteredTask, StoredValueTypeCheck, TypeMismatch,
};
use horsies_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    ValueCodec as CoreValueCodec,
};
use serde::de::DeserializeOwned;

use crate::client::{ChildProcessStart, CodecContext, CodecRole, CodecRoot, Decoded, ValueCodec};
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingDurableFunction, BlockingTask, DatabaseStepTask, DurableFunction, Graph, Task,
};
use crate::registry::CallSpecs;
use crate::runs::{TaskRunId, WorkflowRunId};

/// The registered body of the async task `D`.
#[allow(
    clippy::extra_unused_type_parameters,
    reason = "the signature that `Definitions` registers; the body is written with context.rs"
)]
pub(crate) fn async_task_body<D: Task>(specs: Arc<CallSpecs>) -> RegisteredTask {
    unimplemented!("written with context.rs: the registered body reads the attempt")
}

/// The registered body of the blocking task `D`.
#[allow(
    clippy::extra_unused_type_parameters,
    reason = "the signature that `Definitions` registers; the body is written with context.rs"
)]
pub(crate) fn blocking_task_body<D: BlockingTask>(specs: Arc<CallSpecs>) -> RegisteredTask {
    unimplemented!("written with context.rs: the registered body reads the attempt")
}

/// The registered body of the database step task `D`.
#[allow(
    clippy::extra_unused_type_parameters,
    reason = "the signature that `Definitions` registers; the body is written with context.rs"
)]
pub(crate) fn database_step_body<D: DatabaseStepTask>(specs: Arc<CallSpecs>) -> Arc<dyn DatabaseStepBody> {
    unimplemented!("written with context.rs: the registered body reads the step transaction")
}

/// The registered body of the blocking database step task `D`.
#[allow(
    clippy::extra_unused_type_parameters,
    reason = "the signature that `Definitions` registers; the body is written with context.rs"
)]
pub(crate) fn blocking_database_step_body<D: BlockingDatabaseStepTask>(specs: Arc<CallSpecs>) -> Arc<dyn DatabaseStepBody> {
    unimplemented!("written with context.rs: the registered body reads the step transaction")
}

/// The registered body of the async durable function `D`.
#[allow(
    clippy::extra_unused_type_parameters,
    reason = "the signature that `Definitions` registers; the body is written with context.rs"
)]
pub(crate) fn async_durable_body<D: DurableFunction>(
    specs: Arc<CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
) -> Arc<dyn DurableBody> {
    unimplemented!("written with context.rs: the registered body reads the workflow context")
}

/// The registered body of the blocking durable function `D`.
#[allow(
    clippy::extra_unused_type_parameters,
    reason = "the signature that `Definitions` registers; the body is written with context.rs"
)]
pub(crate) fn blocking_durable_body<D: BlockingDurableFunction>(
    specs: Arc<CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
) -> Arc<dyn DurableBody> {
    unimplemented!("written with context.rs: the registered body reads the workflow context")
}

// ---------------------------------------------------------------------------------------------------------------------
// The graph builder
// ---------------------------------------------------------------------------------------------------------------------

struct GraphBuilderOf<D> {
    specs: Arc<CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: Graph> GraphBuilder for GraphBuilderOf<D> {
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        let result = crate::graph_build::run_graph_build::<D>(&self.specs, ctx);
        Box::pin(std::future::ready(result))
    }
}

/// The graph builder that the worker runs for the graph `D`.
pub(crate) fn graph_builder<D: Graph>(specs: Arc<CallSpecs>) -> Arc<dyn GraphBuilder> {
    Arc::new(GraphBuilderOf::<D> { specs, definition: PhantomData })
}

// ---------------------------------------------------------------------------------------------------------------------
// Stored value type checks (for the live check)
// ---------------------------------------------------------------------------------------------------------------------

struct JsonTypeCheck<V>(PhantomData<fn() -> V>);

impl<V: DeserializeOwned + Send + Sync + 'static> StoredValueTypeCheck for JsonTypeCheck<V> {
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch> {
        serde_json::from_slice::<V>(stored)
            .map(|_| ())
            .map_err(|cause| TypeMismatch { detail: CheckText::new(&cause.to_string()) })
    }
}

/// The check that a stored value reads as the type `V`.
pub(crate) fn json_type_check<V: DeserializeOwned + Send + Sync + 'static>() -> Arc<dyn StoredValueTypeCheck> {
    Arc::new(JsonTypeCheck::<V>(PhantomData))
}

// ---------------------------------------------------------------------------------------------------------------------
// The value codec and the child start hook
// ---------------------------------------------------------------------------------------------------------------------

struct ValueCodecBridge(Arc<dyn ValueCodec>);

fn codec_role_of_core(role: CoreCodecRole) -> CodecRole {
    match role {
        CoreCodecRole::Input => CodecRole::Input,
        CoreCodecRole::Output => CodecRole::Output,
        CoreCodecRole::ErrorData => CodecRole::ErrorData,
        CoreCodecRole::SignalPayload => CodecRole::SignalPayload,
        CoreCodecRole::Reply => CodecRole::Reply,
        CoreCodecRole::PublishedValue => CodecRole::PublishedValue,
        CoreCodecRole::RecordedValue => CodecRole::RecordedValue,
        CoreCodecRole::OutputChunk => CodecRole::OutputChunk,
        CoreCodecRole::StoredScheduleInput => CodecRole::StoredScheduleInput,
        CoreCodecRole::KeyText => CodecRole::KeyText,
        CoreCodecRole::MatchKeyText => CodecRole::MatchKeyText,
    }
}

fn codec_root_of_core(root: CoreCodecRoot) -> CodecRoot {
    match root {
        CoreCodecRoot::TaskRun(id) => CodecRoot::TaskRun(TaskRunId::of_core(id)),
        CoreCodecRoot::WorkflowRun(id) => CodecRoot::WorkflowRun(WorkflowRunId::of_core(id)),
        CoreCodecRoot::Schedule(id) => CodecRoot::Schedule(id),
        CoreCodecRoot::HeldCall(id) => CodecRoot::HeldCall(id),
    }
}

fn codec_context_of_core(ctx: &CoreCodecContext) -> CodecContext {
    CodecContext { role: codec_role_of_core(ctx.role), root: codec_root_of_core(ctx.root) }
}

impl CoreValueCodec for ValueCodecBridge {
    fn encode(&self, plain: &[u8], context: &CoreCodecContext) -> Vec<u8> {
        self.0.encode(plain, &codec_context_of_core(context))
    }

    fn decode(&self, encoded: &[u8], context: &CoreCodecContext) -> Option<Vec<u8>> {
        match self.0.decode(encoded, &codec_context_of_core(context)) {
            Decoded::Bytes(bytes) => Some(bytes),
            Decoded::KeyDestroyed => None,
        }
    }
}

/// The codec of the app as the core's config takes it.
pub(crate) fn app_codec_of(codec: Option<&Arc<dyn ValueCodec>>) -> AppCodec {
    match codec {
        None => AppCodec::PlainValues,
        Some(codec) => AppCodec::Codec(Arc::new(ValueCodecBridge(Arc::clone(codec)))),
    }
}

/// The codec of the app as the core's value layer takes it.
pub(crate) fn core_codec_of(codec: Option<&Arc<dyn ValueCodec>>) -> Arc<dyn CoreValueCodec> {
    match codec {
        None => Arc::new(horsies_core::values::NoValueCodec),
        Some(codec) => Arc::new(ValueCodecBridge(Arc::clone(codec))),
    }
}

/// The child start hook of the worker's `child_process_start`.
pub(crate) fn child_start_hook_of(start: Option<&ChildProcessStart>) -> ChildStartHook {
    match start {
        None => ChildStartHook::NoHook,
        Some(start) => {
            let function = Arc::clone(&start.function);
            ChildStartHook::Run(vec![NamedChildStartHook {
                name: "child_process_start".to_owned(),
                start: Box::new(move |_facts| {
                    let function = Arc::clone(&function);
                    Box::pin(async move {
                        match tokio::task::spawn_blocking(move || function()).await {
                            Ok(()) => Ok(()),
                            Err(refused) => Err(ChildHookFailure { cause: refused.to_string() }),
                        }
                    })
                }),
            }])
        }
    }
}
