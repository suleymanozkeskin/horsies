//! `CoreDurableContext` and `CoreStepTx`: N-API handles for durable workflow
//! wake-ups and database step SQL statements + caller-transaction wire calls.

use chrono::{DateTime, Utc};
use napi::bindgen_prelude::{BigInt, Object, Uint8Array};
use napi::Env;
use napi_derive::napi;
use perennial_core::db::CommandCount;
use perennial_core::host::{
    DurableContextHandle, HookSubject, StepParam, StepRow, StepStatement, StepStatementFailure,
    StepStatementOutcome, StepStatementRefusal, StepStopCause, StepValue, WorkflowRunOrigin,
};
use perennial_core::operations::wire::{WireCall, WireReply};
use perennial_core::refusal::{CoreComponent, DefectCause, DefectSubject, PerennialDefect, RunId};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::spawn_operation;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::values::boundary::{bigint_of_u64, i64_of_bigint};
use crate::values::js_bytes::JsBytes;
use crate::wire::{wire_call_of, NativeWireReply};

#[napi(object)]
pub struct NativeDurableContextMeta {
    pub input: Uint8Array,
    pub origin_json: String,
    pub root_origin_json: String,
}

/// Durable workflow context handle passed to a TypeScript durable body.
#[napi]
pub struct CoreDurableContext {
    handle: DurableContextHandle,
}

impl CoreDurableContext {
    pub fn new(handle: DurableContextHandle) -> Self {
        Self { handle }
    }
}

#[napi]
impl CoreDurableContext {
    #[napi(ts_return_type = "NativeEnvelope<NativeDurableContextMeta>")]
    pub fn metadata(&self) -> Envelope<NativeDurableContextMeta> {
        sync_call("CoreDurableContext.metadata", || {
            let facts = self.handle.facts();
            Envelope::Value(NativeDurableContextMeta {
                input: Uint8Array::new(facts.input.clone()),
                origin_json: workflow_origin_json(&facts.origin),
                root_origin_json: workflow_origin_json(&facts.root_origin),
            })
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn dispatch_wire<'env>(
        &self,
        env: &'env Env,
        #[napi(ts_arg_type = "Uint8Array")] meta: JsBytes,
        #[napi(ts_arg_type = "Uint8Array")] values: JsBytes,
    ) -> napi::Result<Object<'env>> {
        let handle = self.handle.clone();
        let call = wire_call_of(meta, values);
        spawn_operation(
            env,
            "CoreDurableContext.dispatch_wire",
            CallKind::Write,
            move |_core| async move { NativeWireReply::from(handle.dispatch_wire_bytes(call).await) },
        )
    }

    #[napi(ts_return_type = "NativeEnvelope<NativeWireReply>")]
    pub fn segment_steps_left(&self) -> Envelope<NativeWireReply> {
        sync_call("CoreDurableContext.segment_steps_left", || {
            Envelope::Value(NativeWireReply::from(self.handle.segment_steps_left_wire()))
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<NativeWireReply>")]
    pub fn new_segment(
        &self,
        #[napi(ts_arg_type = "Uint8Array")] meta: JsBytes,
        #[napi(ts_arg_type = "Uint8Array")] values: JsBytes,
    ) -> Envelope<NativeWireReply> {
        sync_call("CoreDurableContext.new_segment", || {
            let call = wire_call_of(meta, values);
            Envelope::Value(NativeWireReply::from(self.handle.new_segment_wire(&call)))
        })
    }
}

pub fn workflow_origin_json(origin: &WorkflowRunOrigin) -> String {
    let val = match origin {
        WorkflowRunOrigin::SentByCaller => json!({ "kind": "SENT_BY_CALLER" }),
        WorkflowRunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => json!({
            "kind": "SCHEDULED_FIRE",
            "schedule": schedule,
            "fire_time_us": fire_time.timestamp_micros(),
        }),
        WorkflowRunOrigin::SentByRun { run, step } => {
            let run_kind = match run {
                RunId::Task(_) => "TASK",
                RunId::Workflow(_) => "WORKFLOW",
            };
            json!({
                "kind": "SENT_BY_RUN",
                "run_id": run.uuid().to_string(),
                "run_kind": run_kind,
                "step": step,
            })
        }
        WorkflowRunOrigin::RerunOf { source } => json!({
            "kind": "RERUN_OF",
            "source_id": source.to_string(),
            "source_kind": "WORKFLOW",
        }),
        WorkflowRunOrigin::EndHookOf { run, subject } => {
            let step = match subject {
                HookSubject::RunEnd => None,
                HookSubject::StepEnd { step } => Some(*step),
            };
            json!({
                "kind": "END_HOOK_OF",
                "run_id": run.to_string(),
                "step": step,
            })
        }
    };
    val.to_string()
}

/// Request sent from a TypeScript database step body to its open `DatabaseStepTx`.
pub enum StepTxMsg {
    Statement {
        statement: StepStatement,
        reply: oneshot::Sender<StepStatementOutcome>,
    },
    CallerWire {
        call: WireCall,
        reply: oneshot::Sender<WireReply>,
    },
}

/// One typed parameter passed from TypeScript into `CoreStepTx.executeStatement`.
#[napi(object, object_to_js = false)]
pub struct NativeStepParam {
    pub kind: String,
    pub text_value: Option<String>,
    #[napi(ts_type = "Uint8Array")]
    pub bytes_value: Option<JsBytes>,
    pub int_value: Option<BigInt>,
    pub float_value: Option<f64>,
    pub bool_value: Option<bool>,
}

/// One typed cell returned from `CoreStepTx.executeStatement`.
#[napi(object)]
pub struct NativeStepCell {
    pub kind: String,
    pub text_value: Option<String>,
    pub bytes_value: Option<Uint8Array>,
    pub int_value: Option<BigInt>,
    pub float_value: Option<f64>,
    pub bool_value: Option<bool>,
}

/// The count of the command of a statement: `ROWS` with `rows`, or
/// `NO_COUNT` for a command that has none.
#[napi(object)]
pub struct NativeCommandCount {
    pub kind: String,
    pub rows: Option<BigInt>,
}

/// Result of executing one SQL statement inside a database step. An outcome of
/// the kind `ROWS` has `rows` and `count`.
#[napi(object)]
pub struct NativeStepOutcome {
    pub kind: String,
    pub rows: Option<Vec<Vec<NativeStepCell>>>,
    pub count: Option<NativeCommandCount>,
    pub failure: Option<String>,
    pub sqlstate: Option<String>,
    pub refusal: Option<String>,
    pub message: Option<String>,
}

/// Handle passed to a TypeScript database step body to execute SQL statements
/// and caller-transaction operations inside the step's active transaction.
#[napi]
pub struct CoreStepTx {
    sender: mpsc::Sender<StepTxMsg>,
}

impl CoreStepTx {
    pub fn pair() -> (Self, mpsc::Receiver<StepTxMsg>) {
        let (sender, receiver) = mpsc::channel(1);
        (Self { sender }, receiver)
    }
}

#[napi]
impl CoreStepTx {
    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeStepOutcome>>")]
    pub fn execute_statement<'env>(
        &self,
        env: &'env Env,
        sql: String,
        params: Vec<NativeStepParam>,
    ) -> napi::Result<Object<'env>> {
        let parsed = parse_step_params(params);
        match parsed {
            Ok(parsed_params) => {
                let statement = StepStatement {
                    sql,
                    params: parsed_params,
                };
                let sender = self.sender.clone();
                spawn_operation(
                    env,
                    "CoreStepTx.execute_statement",
                    CallKind::Write,
                    move |_core| async move {
                        let outcome = send_step_stmt(&sender, statement).await;
                        native_step_outcome(outcome)
                    },
                )
            }
            Err(rule) => {
                let (deferred, promise) = env.create_deferred()?;
                crate::call::operation::resolve(
                    deferred,
                    Envelope::<NativeStepOutcome>::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreStepTx.execute_statement".to_owned(),
                        rule,
                    }),
                );
                Ok(promise)
            }
        }
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWireReply>>")]
    pub fn run_caller_wire<'env>(
        &self,
        env: &'env Env,
        #[napi(ts_arg_type = "Uint8Array")] meta: JsBytes,
        #[napi(ts_arg_type = "Uint8Array")] values: JsBytes,
    ) -> napi::Result<Object<'env>> {
        let call = wire_call_of(meta, values);
        let sender = self.sender.clone();
        spawn_operation(
            env,
            "CoreStepTx.run_caller_wire",
            CallKind::Write,
            move |_core| async move {
                match send_step_caller_wire(&sender, call).await {
                    Some(reply) => NativeWireReply::from(reply),
                    None => PerennialDefect {
                        subject: DefectSubject::Component(CoreComponent::DurableContext),
                        cause: DefectCause::ClientUsedAfterClose,
                    }
                    .raise(),
                }
            },
        )
    }
}

async fn send_step_stmt(
    sender: &mpsc::Sender<StepTxMsg>,
    statement: StepStatement,
) -> StepStatementOutcome {
    let (reply, rx) = oneshot::channel();
    if sender
        .send(StepTxMsg::Statement { statement, reply })
        .await
        .is_err()
    {
        return StepStatementOutcome::Refused(StepStatementRefusal::NoOpenStep);
    }
    match rx.await {
        Ok(outcome) => outcome,
        Err(_) => StepStatementOutcome::Failed(StepStatementFailure::OutcomeUnknown {
            message: "the step statement channel closed before it answered".to_owned(),
        }),
    }
}

async fn send_step_caller_wire(
    sender: &mpsc::Sender<StepTxMsg>,
    call: WireCall,
) -> Option<WireReply> {
    let (reply, rx) = oneshot::channel();
    if sender
        .send(StepTxMsg::CallerWire { call, reply })
        .await
        .is_err()
    {
        return None;
    }
    rx.await.ok()
}

fn parse_step_params(params: Vec<NativeStepParam>) -> Result<Vec<StepParam>, String> {
    let mut out = Vec::with_capacity(params.len());
    for param in params {
        let parsed = match param.kind.as_str() {
            "NULL" => StepParam::Null,
            "TEXT" => StepParam::Text(
                param
                    .text_value
                    .ok_or_else(|| "TEXT step param missing textValue".to_owned())?,
            ),
            "BYTES" => StepParam::Bytes(
                param
                    .bytes_value
                    .ok_or_else(|| "BYTES step param missing bytesValue".to_owned())?
                    .into_vec(),
            ),
            "INT64" => {
                let bi = param
                    .int_value
                    .ok_or_else(|| "INT64 step param missing intValue".to_owned())?;
                let v = i64_of_bigint("intValue", &bi).map_err(|e| e.rule)?;
                StepParam::Int64(v)
            }
            "FLOAT64" => StepParam::Float64(
                param
                    .float_value
                    .ok_or_else(|| "FLOAT64 step param missing floatValue".to_owned())?,
            ),
            "BOOL" => StepParam::Bool(
                param
                    .bool_value
                    .ok_or_else(|| "BOOL step param missing boolValue".to_owned())?,
            ),
            "JSON" => StepParam::Json(
                param
                    .text_value
                    .ok_or_else(|| "JSON step param missing textValue".to_owned())?,
            ),
            "TIMESTAMP" => {
                let bi = param
                    .int_value
                    .ok_or_else(|| "TIMESTAMP step param missing intValue".to_owned())?;
                let micros = i64_of_bigint("intValue", &bi).map_err(|e| e.rule)?;
                let dt = DateTime::<Utc>::from_timestamp_micros(micros)
                    .ok_or_else(|| "TIMESTAMP step param out of range".to_owned())?;
                StepParam::Timestamp(dt)
            }
            "UUID" => {
                let text = param
                    .text_value
                    .ok_or_else(|| "UUID step param missing textValue".to_owned())?;
                let u = Uuid::parse_str(&text)
                    .map_err(|e| format!("invalid UUID step param {text:?}: {e}"))?;
                StepParam::Uuid(u)
            }
            other => return Err(format!("unknown step param kind {other:?}")),
        };
        out.push(parsed);
    }
    Ok(out)
}

fn native_step_outcome(outcome: StepStatementOutcome) -> NativeStepOutcome {
    match outcome {
        StepStatementOutcome::Rows { rows, count } => NativeStepOutcome {
            kind: "ROWS".to_owned(),
            rows: Some(rows.into_iter().map(native_step_row).collect()),
            count: Some(native_command_count(count)),
            failure: None,
            sqlstate: None,
            refusal: None,
            message: None,
        },
        StepStatementOutcome::Failed(failure) => match failure {
            StepStatementFailure::ServerRefused { sqlstate, message } => NativeStepOutcome {
                kind: "FAILED".to_owned(),
                rows: None,
                count: None,
                failure: Some("SERVER_REFUSED".to_owned()),
                sqlstate: Some(sqlstate),
                refusal: None,
                message: Some(message),
            },
            StepStatementFailure::NotSent { message } => NativeStepOutcome {
                kind: "FAILED".to_owned(),
                rows: None,
                count: None,
                failure: Some("NOT_SENT".to_owned()),
                sqlstate: None,
                refusal: None,
                message: Some(message),
            },
            StepStatementFailure::OutcomeUnknown { message } => NativeStepOutcome {
                kind: "FAILED".to_owned(),
                rows: None,
                count: None,
                failure: Some("OUTCOME_UNKNOWN".to_owned()),
                sqlstate: None,
                refusal: None,
                message: Some(message),
            },
        },
        StepStatementOutcome::Refused(refusal) => {
            let code = match refusal {
                StepStatementRefusal::NoOpenStep => "NO_OPEN_STEP",
                StepStatementRefusal::TransactionControl { .. } => "TRANSACTION_CONTROL",
                StepStatementRefusal::TransactionAborted { .. } => "TRANSACTION_ABORTED",
                StepStatementRefusal::StepStopped { by } => match by {
                    StepStopCause::StepTimeout => "STEP_TIMEOUT_PASSED",
                    StepStopCause::WakeUpStopped => "WAKE_UP_STOPPED",
                    StepStopCause::RunEnding => "WORKFLOW_RUN_ENDING",
                },
                StepStatementRefusal::AnswerTooLarge { .. } => "ANSWER_TOO_LARGE",
                StepStatementRefusal::ColumnTypeNotSupported { .. } => "COLUMN_TYPE_NOT_SUPPORTED",
            };
            NativeStepOutcome {
                kind: "REFUSED".to_owned(),
                rows: None,
                count: None,
                failure: None,
                sqlstate: None,
                refusal: Some(code.to_owned()),
                message: Some(refusal.to_string()),
            }
        }
    }
}

fn native_command_count(count: CommandCount) -> NativeCommandCount {
    match count {
        CommandCount::Rows(rows) => NativeCommandCount {
            kind: "ROWS".to_owned(),
            rows: Some(bigint_of_u64(rows)),
        },
        CommandCount::NoCount => NativeCommandCount {
            kind: "NO_COUNT".to_owned(),
            rows: None,
        },
    }
}

fn native_step_row(row: StepRow) -> Vec<NativeStepCell> {
    row.values
        .into_iter()
        .map(|cell| match cell {
            StepValue::Null => NativeStepCell {
                kind: "NULL".to_owned(),
                text_value: None,
                bytes_value: None,
                int_value: None,
                float_value: None,
                bool_value: None,
            },
            StepValue::Text(s) => NativeStepCell {
                kind: "TEXT".to_owned(),
                text_value: Some(s),
                bytes_value: None,
                int_value: None,
                float_value: None,
                bool_value: None,
            },
            StepValue::Bytes(b) => NativeStepCell {
                kind: "BYTES".to_owned(),
                text_value: None,
                bytes_value: Some(Uint8Array::new(b)),
                int_value: None,
                float_value: None,
                bool_value: None,
            },
            StepValue::Int64(n) => NativeStepCell {
                kind: "INT64".to_owned(),
                text_value: None,
                bytes_value: None,
                int_value: Some(crate::values::boundary::bigint_of_i64(n)),
                float_value: None,
                bool_value: None,
            },
            StepValue::Float64(f) => NativeStepCell {
                kind: "FLOAT64".to_owned(),
                text_value: None,
                bytes_value: None,
                int_value: None,
                float_value: Some(f),
                bool_value: None,
            },
            StepValue::Bool(b) => NativeStepCell {
                kind: "BOOL".to_owned(),
                text_value: None,
                bytes_value: None,
                int_value: None,
                float_value: None,
                bool_value: Some(b),
            },
            StepValue::Json(j) => NativeStepCell {
                kind: "JSON".to_owned(),
                text_value: Some(j),
                bytes_value: None,
                int_value: None,
                float_value: None,
                bool_value: None,
            },
            StepValue::Timestamp(dt) => NativeStepCell {
                kind: "TIMESTAMP".to_owned(),
                text_value: None,
                bytes_value: None,
                int_value: Some(crate::values::boundary::bigint_of_i64(
                    dt.timestamp_micros(),
                )),
                float_value: None,
                bool_value: None,
            },
            StepValue::Uuid(u) => NativeStepCell {
                kind: "UUID".to_owned(),
                text_value: Some(u.to_string()),
                bytes_value: None,
                int_value: None,
                float_value: None,
                bool_value: None,
            },
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_dropped_step_statement_reply_is_outcome_unknown_not_no_open_step() {
        let (sender, mut receiver) = CoreStepTx::pair();
        let holder = tokio::spawn(async move {
            let message = receiver.recv().await.expect("the statement message");
            match message {
                StepTxMsg::Statement {
                    statement: _,
                    reply,
                } => drop(reply),
                StepTxMsg::CallerWire { .. } => unreachable!("the test sends a statement"),
            }
        });
        let outcome = send_step_stmt(
            &sender.sender,
            StepStatement {
                sql: "SELECT 1".to_owned(),
                params: Vec::new(),
            },
        )
        .await;
        holder.await.expect("the test holder ends");
        match outcome {
            StepStatementOutcome::Failed(StepStatementFailure::OutcomeUnknown { .. }) => {}
            other => panic!("a dropped reply is OUTCOME_UNKNOWN, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_closed_step_channel_is_no_open_step() {
        let (sender, receiver) = CoreStepTx::pair();
        drop(receiver);
        let outcome = send_step_stmt(
            &sender.sender,
            StepStatement {
                sql: "SELECT 1".to_owned(),
                params: Vec::new(),
            },
        )
        .await;
        assert!(matches!(
            outcome,
            StepStatementOutcome::Refused(StepStatementRefusal::NoOpenStep)
        ));
    }
}
