//! Caller transactions, outbox transactions, deferred calls, and `call_answer`.
//!
//! Bridges the v9 [`CallerConnection`] trait into the core's
//! [`horsies_core::operations::caller::CallerTransaction`] statement contract,
//! dispatches every inline/deferred/outbox caller operation through
//! [`Link::run_caller`], and decodes [`DeferredCall`] answers from
//! [`horsies_core::operations::sends::keyed::CallAnswer`].

use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use horsies_core::operations::caller::signals::{
    SignalInCallerAnswer, SignalOrStartWorkflowInCaller, SignalWorkflowInCaller,
};
use horsies_core::operations::caller::task_send::{
    CallerBatchAnswer, CallerRerunAnswer, CallerSendAnswer, RerunTaskRunInCaller,
    SendTaskBatchInCaller, SendTaskInCaller,
};
use horsies_core::operations::caller::workflow_start::{
    HeldCallAnswer, RerunWorkflowRunInCaller, StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use horsies_core::operations::caller::{
    BoundedRows, CallerBatchOutcome, CallerRerunOutcome, CallerResult, CallerRow,
    CallerSendOutcome, CallerStatement, CallerTransaction as CoreCallerTransaction, CallerType,
    CallerWorkflowRerunOutcome, DeferredCallRecord, RowShape, SqlStateCode, SqlStateOf,
    StatementValue,
};
use horsies_core::operations::sends::keyed::{
    AppliedCommandOutcome, CallAnswer as CoreCallAnswer, CallAnswerState,
};
use horsies_core::operations::wire::families::caller::database::CallerDatabaseWire;
use horsies_core::operations::wire::families::caller::InCaller;
use horsies_core::operations::wire::families::sends::requests::CallAnswerRequest;
use uuid::Uuid;

use crate::app::{
    BatchItem, CallAnswerError, CallerConnection, CallerStatementError, Client, ClientShared,
    DeferredCall, TaskTransactionRerunError, TransactionBatch, TransactionBatchError,
    TransactionCallError, WorkflowTransactionRerunError,
};
use crate::context::SignaledOrStarted;
use crate::definitions::{HorsiesError, Once, SignalCall, TaskCall, Value, WorkflowCall};
use crate::refusal_map::{any_refusal_of_struct, refusal_of, AnyRefusal, FromAnyRefusal};
use crate::results::{CallName, InvalidCall};
use crate::runs::{
    BatchSent, CallAnswer, EncodedValue, Sent, SignalSent, Started, TaskRunId, TaskRunRef,
    WorkflowRunId, WorkflowRunRef,
};
use crate::wire;

// ---------------------------------------------------------------------------------------------------------------------
// AnswerDecoder for DeferredCall<S>
// ---------------------------------------------------------------------------------------------------------------------

/// Decodes a core [`AppliedCommandOutcome`] into the typed answer `S` of a
/// [`DeferredCall<S>`]. Supports both `'static` closures and non-`'static`
/// template functions (used by `rerun` / `rerun_keyed`).
pub(crate) struct AnswerDecoder<S>(AnswerDecoderInner<S>);

enum AnswerDecoderInner<S> {
    Closure(Arc<dyn Fn(AppliedCommandOutcome) -> S + Send + Sync>),
    Template {
        template: Arc<S>,
        apply: fn(&S, AppliedCommandOutcome) -> S,
    },
}

impl<S> Clone for AnswerDecoder<S> {
    fn clone(&self) -> Self {
        match &self.0 {
            AnswerDecoderInner::Closure(f) => Self(AnswerDecoderInner::Closure(Arc::clone(f))),
            AnswerDecoderInner::Template { template, apply } => {
                Self(AnswerDecoderInner::Template {
                    template: Arc::clone(template),
                    apply: *apply,
                })
            }
        }
    }
}

impl<S> AnswerDecoder<S> {
    pub(crate) fn new(f: impl Fn(AppliedCommandOutcome) -> S + Send + Sync + 'static) -> Self {
        Self(AnswerDecoderInner::Closure(Arc::new(f)))
    }

    pub(crate) fn with_template(template: S, apply: fn(&S, AppliedCommandOutcome) -> S) -> Self {
        Self(AnswerDecoderInner::Template {
            template: Arc::new(template),
            apply,
        })
    }

    pub(crate) fn decode(&self, outcome: AppliedCommandOutcome) -> S {
        match &self.0 {
            AnswerDecoderInner::Closure(f) => (f)(outcome),
            AnswerDecoderInner::Template { template, apply } => (apply)(template.as_ref(), outcome),
        }
    }
}

fn unexpected_applied(call: &str, outcome: &AppliedCommandOutcome) -> ! {
    crate::link::defect(
        "call_answer".to_owned(),
        format!("call_answer for {call} returned unexpected applied outcome: {outcome:?}"),
    )
}

fn deferred_text(record: &DeferredCallRecord) -> String {
    crate::link::text_of(record.to_text())
}

fn encoded_applied_outcome(outcome: AppliedCommandOutcome) -> EncodedValue {
    let value = match outcome {
        AppliedCommandOutcome::TaskSent { task_run_id } => {
            serde_json::json!({ "kind": "task_sent", "task_run_id": task_run_id })
        }
        AppliedCommandOutcome::TaskRerunApplied {
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
        } => serde_json::json!({
            "kind": "task_rerun_applied",
            "new_task_run_id": new_task_run_id,
            "source_task_run_id": source_task_run_id,
            "rerun_root_task_run_id": rerun_root_task_run_id,
        }),
        AppliedCommandOutcome::TaskKeyReplayed { task_run_id, .. } => {
            serde_json::json!({ "kind": "task_key_replayed", "task_run_id": task_run_id })
        }
        AppliedCommandOutcome::TaskBatchApplied {
            item_count,
            sent_count,
            replayed_count,
            items,
        } => serde_json::json!({
            "kind": "task_batch_applied",
            "item_count": item_count,
            "sent_count": sent_count,
            "replayed_count": replayed_count,
            "items": items.into_iter().map(|i| serde_json::json!({
                "task_run_id": i.task_run_id,
                "replayed": i.replayed,
            })).collect::<Vec<_>>(),
        }),
        AppliedCommandOutcome::WorkflowStarted { workflow_run_id } => {
            serde_json::json!({ "kind": "workflow_started", "workflow_run_id": workflow_run_id })
        }
        AppliedCommandOutcome::WorkflowKeyReplayed {
            workflow_run_id, ..
        } => serde_json::json!({
            "kind": "workflow_key_replayed",
            "workflow_run_id": workflow_run_id,
        }),
        AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id,
            rerun_of_workflow_run_id,
            rerun_root_workflow_run_id,
        } => serde_json::json!({
            "kind": "workflow_rerun_applied",
            "workflow_run_id": workflow_run_id,
            "rerun_of_workflow_run_id": rerun_of_workflow_run_id,
            "rerun_root_workflow_run_id": rerun_root_workflow_run_id,
        }),
        AppliedCommandOutcome::WorkflowBatchApplied {
            item_count,
            started_count,
            replayed_count,
            items,
        } => serde_json::json!({
            "kind": "workflow_batch_applied",
            "item_count": item_count,
            "started_count": started_count,
            "replayed_count": replayed_count,
            "items": items.into_iter().map(|i| serde_json::json!({
                "workflow_run_id": i.workflow_run_id,
                "replayed": i.replayed,
            })).collect::<Vec<_>>(),
        }),
        AppliedCommandOutcome::SignalSent { receiver, .. } => {
            serde_json::json!({ "kind": "signal_sent", "workflow_run_id": receiver.workflow_run_id })
        }
        AppliedCommandOutcome::RunStartedWithSignal {
            run, signal_seq, ..
        } => serde_json::json!({
            "kind": "run_started_with_signal",
            "workflow_run_id": run.workflow_run_id,
            "signal_seq": signal_seq,
        }),
        AppliedCommandOutcome::SignaledOpenRun { run, .. } => serde_json::json!({
            "kind": "signaled_open_run",
            "workflow_run_id": run.workflow_run_id,
        }),
    };
    let text = serde_json::to_string(&value).unwrap_or_else(|cause| {
        crate::link::defect(
            "call_answer".to_owned(),
            format!("failed to encode applied outcome JSON: {cause}"),
        )
    });
    let size_bytes = text.len() as u64;
    EncodedValue { text, size_bytes }
}

pub(crate) fn parse_deferred_call(text: &str) -> Result<DeferredCall<EncodedValue>, InvalidCall> {
    DeferredCallRecord::parse(text).map_err(|err| crate::link::invalid_text(&err))?;
    Ok(DeferredCall::of_parts(
        text.to_owned(),
        AnswerDecoder::new(encoded_applied_outcome),
    ))
}

pub(crate) async fn call_answer<S>(
    client: &Client,
    call: &DeferredCall<S>,
) -> Result<CallAnswer<S>, CallAnswerError> {
    let call_text = wire::text(CallName::CallAnswer, "call", call.text())
        .map_err(|invalid| any_refusal_of_struct(AnyRefusal::InvalidCall(invalid)))?;
    match client
        .shared
        .link
        .run::<CoreCallAnswer>(CallAnswerRequest { call: call_text })
        .await
    {
        Ok(CallAnswerState::Applied(outcome)) => Ok(CallAnswer::Applied(call.decode(outcome))),
        Ok(CallAnswerState::NotYetApplied) => Ok(CallAnswer::NotYetApplied),
        Ok(CallAnswerState::NotCommittedYet) => Ok(CallAnswer::NotCommittedYet),
        Ok(CallAnswerState::NotCommitted) => Ok(CallAnswer::NotCommitted),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// CallerConnection -> horsies_core::operations::caller::CallerTransaction adapter
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug)]
pub(crate) struct DriverError(CallerStatementError);

impl std::fmt::Display for DriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.message)
    }
}

impl std::error::Error for DriverError {}

pub(crate) struct ConnectionAdapter<'c, C: CallerConnection>(&'c mut C);

impl<'c, C: CallerConnection> CoreCallerTransaction for ConnectionAdapter<'c, C> {
    type Error = DriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, Self::Error> {
        let (sql, owned_params) = prepare_sql_and_params(statement);
        let param_refs: Vec<&str> = owned_params.iter().map(String::as_str).collect();
        match statement.shape() {
            RowShape::NoRows => {
                let count = self
                    .0
                    .execute(&sql, &param_refs)
                    .await
                    .map_err(DriverError)?;
                Ok(CallerResult::Affected(count))
            }
            RowShape::One => {
                let raw_rows = self.0.query(&sql, &param_refs).await.map_err(DriverError)?;
                if raw_rows.len() != 1 {
                    let parsed = parse_rows(statement, raw_rows).map_err(DriverError)?;
                    let bound =
                        horsies_core::operations::caller::RowBound::new(parsed.len().max(1))
                            .unwrap_or_else(|_| {
                                crate::link::defect(
                                    "caller_transaction".to_owned(),
                                    "row bound overflow on shape mismatch".to_owned(),
                                )
                            });
                    let bounded =
                        BoundedRows::new(statement.name(), bound, parsed).unwrap_or_else(|e| {
                            crate::link::defect("caller_transaction".to_owned(), e.to_string())
                        });
                    return Ok(CallerResult::Rows(bounded));
                }
                let mut parsed = parse_rows(statement, raw_rows).map_err(DriverError)?;
                let row = parsed.remove(0);
                Ok(CallerResult::One(row))
            }
            RowShape::AtMost(bound) => {
                let raw_rows = self.0.query(&sql, &param_refs).await.map_err(DriverError)?;
                let parsed = parse_rows(statement, raw_rows).map_err(DriverError)?;
                let bounded = BoundedRows::new(statement.name(), bound, parsed).map_err(|e| {
                    DriverError(CallerStatementError {
                        sqlstate: String::new(),
                        message: e.to_string(),
                    })
                })?;
                Ok(CallerResult::Rows(bounded))
            }
        }
    }

    fn sql_state(error: &Self::Error) -> SqlStateOf {
        let code = error.0.sqlstate.trim();
        if code.is_empty() {
            SqlStateOf::NotADatabaseError
        } else if let Ok(parsed) = SqlStateCode::parse(code) {
            if parsed.class() == "08" {
                SqlStateOf::Database(parsed)
            } else {
                SqlStateOf::Database(parsed)
            }
        } else {
            SqlStateOf::DatabaseCodeMalformed
        }
    }
}

/// Rewrites any `StatementValue::Null` placeholders `$k` in `statement.sql()`
/// into `NULL` (outside quoted literals and identifiers), renumbers remaining
/// placeholders, and formats non-null parameter values as PostgreSQL text.
fn prepare_sql_and_params(statement: &CallerStatement) -> (String, Vec<String>) {
    let params = statement.parameters();
    let mut new_index: Vec<Option<usize>> = Vec::with_capacity(params.len());
    let mut owned: Vec<String> = Vec::with_capacity(params.len());
    for value in params {
        if matches!(value, StatementValue::Null(_)) {
            new_index.push(None);
        } else {
            owned.push(format_pg_param(value));
            new_index.push(Some(owned.len()));
        }
    }
    if new_index.iter().all(Option::is_some) {
        return (statement.sql().to_owned(), owned);
    }
    let sql = rewrite_sql_placeholders(statement.sql(), &new_index);
    (sql, owned)
}

fn rewrite_sql_placeholders(sql: &str, new_index: &[Option<usize>]) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut in_single = false;
    let mut in_double = false;
    let mut chars = sql.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if in_single {
            out.push(ch);
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        if in_double {
            out.push(ch);
            if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if ch == '\'' {
            in_single = true;
            out.push(ch);
            continue;
        }
        if ch == '"' {
            in_double = true;
            out.push(ch);
            continue;
        }
        if ch == '$' {
            let start = idx + 1;
            let mut end = start;
            while let Some(&(at, digit)) = chars.peek() {
                if !digit.is_ascii_digit() {
                    break;
                }
                end = at + 1;
                let _ = chars.next();
            }
            if end > start {
                if let Ok(pos) = sql[start..end].parse::<usize>() {
                    if let Some(slot) = pos.checked_sub(1).and_then(|s| new_index.get(s)) {
                        match slot {
                            Some(mapped) => {
                                out.push('$');
                                out.push_str(&mapped.to_string());
                            }
                            None => out.push_str("NULL"),
                        }
                        continue;
                    }
                }
                out.push('$');
                out.push_str(&sql[start..end]);
                continue;
            }
        }
        out.push(ch);
    }
    out
}

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn hex_decode(hex: &str) -> Result<Vec<u8>, String> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(format!(
            "odd-length hex bytea literal ({} chars)",
            bytes.len()
        ));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        other => Err(format!("invalid hex character byte 0x{other:02x}")),
    }
}

pub(crate) fn format_pg_array_text_elem(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        if ch == '\\' || ch == '"' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

fn format_pg_param(value: &StatementValue) -> String {
    match value {
        StatementValue::Bool(b) => if *b { "true" } else { "false" }.to_owned(),
        StatementValue::Int2(v) => v.to_string(),
        StatementValue::Int4(v) => v.to_string(),
        StatementValue::Int8(v) => v.to_string(),
        StatementValue::Text(s) => s.clone(),
        StatementValue::Bytea(b) => format!("\\x{}", hex_encode(b)),
        StatementValue::Uuid(u) => u.hyphenated().to_string(),
        StatementValue::Timestamptz(t) => t.to_rfc3339(),
        StatementValue::Int2Array(vs) => format_plain_array(vs.iter().map(i16::to_string)),
        StatementValue::Int4Array(vs) => format_plain_array(vs.iter().map(i32::to_string)),
        StatementValue::Int8Array(vs) => format_plain_array(vs.iter().map(i64::to_string)),
        StatementValue::UuidArray(vs) => {
            format_plain_array(vs.iter().map(|u| u.hyphenated().to_string()))
        }
        StatementValue::TextArray(vs) => {
            format_plain_array(vs.iter().map(|s| format_pg_array_text_elem(s)))
        }
        StatementValue::ByteaArray(vs) => format_plain_array(
            vs.iter()
                .map(|b| format_pg_array_text_elem(&format!("\\x{}", hex_encode(b)))),
        ),
        StatementValue::TimestamptzArray(vs) => format_plain_array(
            vs.iter()
                .map(|t| format_pg_array_text_elem(&t.to_rfc3339())),
        ),
        StatementValue::Null(_) => String::new(),
    }
}

fn format_plain_array(items: impl Iterator<Item = String>) -> String {
    let mut out = String::from("{");
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&item);
    }
    out.push('}');
    out
}

fn parse_rows(
    statement: &CallerStatement,
    raw_rows: Vec<Vec<Option<String>>>,
) -> Result<Vec<CallerRow>, CallerStatementError> {
    let columns = statement.columns();
    let mut rows = Vec::with_capacity(raw_rows.len());
    for raw_row in raw_rows {
        let mut values = Vec::with_capacity(raw_row.len());
        for (i, cell) in raw_row.into_iter().enumerate() {
            let Some(col) = columns.get(i) else {
                return Err(CallerStatementError {
                    sqlstate: String::new(),
                    message: format!(
                        "statement `{}` returned more than {} columns",
                        statement.name(),
                        columns.len()
                    ),
                });
            };
            let parsed = parse_cell(col.value_type, cell).map_err(|msg| CallerStatementError {
                sqlstate: String::new(),
                message: format!(
                    "statement `{}` column `{}` decode error: {msg}",
                    statement.name(),
                    col.name
                ),
            })?;
            values.push(parsed);
        }
        rows.push(CallerRow::new(values));
    }
    Ok(rows)
}

fn parse_cell(ty: CallerType, cell: Option<String>) -> Result<StatementValue, String> {
    let Some(text) = cell else {
        return Ok(StatementValue::Null(ty));
    };
    match ty {
        CallerType::Bool => parse_pg_bool(&text).map(StatementValue::Bool),
        CallerType::Int2 => text
            .parse::<i16>()
            .map(StatementValue::Int2)
            .map_err(|e| e.to_string()),
        CallerType::Int4 => text
            .parse::<i32>()
            .map(StatementValue::Int4)
            .map_err(|e| e.to_string()),
        CallerType::Int8 => text
            .parse::<i64>()
            .map(StatementValue::Int8)
            .map_err(|e| e.to_string()),
        CallerType::Text => Ok(StatementValue::Text(text)),
        CallerType::Bytea => parse_pg_bytea(&text).map(StatementValue::Bytea),
        CallerType::Uuid => Uuid::parse_str(&text)
            .map(StatementValue::Uuid)
            .map_err(|e| e.to_string()),
        CallerType::Timestamptz => parse_pg_timestamptz(&text).map(StatementValue::Timestamptz),
        CallerType::Int2Array => parse_pg_array(&text)?
            .into_iter()
            .map(|s| s.parse::<i16>().map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::Int2Array),
        CallerType::Int4Array => parse_pg_array(&text)?
            .into_iter()
            .map(|s| s.parse::<i32>().map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::Int4Array),
        CallerType::Int8Array => parse_pg_array(&text)?
            .into_iter()
            .map(|s| s.parse::<i64>().map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::Int8Array),
        CallerType::TextArray => parse_pg_array(&text).map(StatementValue::TextArray),
        CallerType::ByteaArray => parse_pg_array(&text)?
            .into_iter()
            .map(|s| parse_pg_bytea(&s))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::ByteaArray),
        CallerType::UuidArray => parse_pg_array(&text)?
            .into_iter()
            .map(|s| Uuid::parse_str(&s).map_err(|e| e.to_string()))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::UuidArray),
        CallerType::TimestamptzArray => parse_pg_array(&text)?
            .into_iter()
            .map(|s| parse_pg_timestamptz(&s))
            .collect::<Result<Vec<_>, _>>()
            .map(StatementValue::TimestamptzArray),
    }
}

pub(crate) fn parse_pg_bool(text: &str) -> Result<bool, String> {
    match text {
        "t" | "true" | "TRUE" | "1" => Ok(true),
        "f" | "false" | "FALSE" | "0" => Ok(false),
        other => Err(format!("invalid boolean text {other:?}")),
    }
}

pub(crate) fn parse_pg_bytea(text: &str) -> Result<Vec<u8>, String> {
    if let Some(hex) = text
        .strip_prefix("\\x")
        .or_else(|| text.strip_prefix("\\X"))
    {
        return hex_decode(hex);
    }
    let mut out = Vec::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                out.push(b'\\');
                i += 2;
                continue;
            }
            if i + 3 < bytes.len()
                && bytes[i + 1].is_ascii_digit()
                && bytes[i + 2].is_ascii_digit()
                && bytes[i + 3].is_ascii_digit()
            {
                let oct = std::str::from_utf8(&bytes[i + 1..i + 4]).map_err(|e| e.to_string())?;
                let val = u8::from_str_radix(oct, 8).map_err(|e| e.to_string())?;
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    Ok(out)
}

pub(crate) fn parse_pg_timestamptz(text: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return Ok(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(text, fmt) {
            return Ok(dt.with_timezone(&Utc));
        }
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(Utc.from_utc_datetime(&naive));
    }
    Err(format!("invalid timestamptz text {text:?}"))
}

pub(crate) fn parse_pg_array(text: &str) -> Result<Vec<String>, String> {
    let inner = text
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| format!("array literal missing braces: {text:?}"))?;
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    let mut chars = inner.chars().peekable();
    while chars.peek().is_some() {
        if chars.peek() == Some(&'"') {
            let _ = chars.next();
            let mut item = String::new();
            let mut closed = false;
            while let Some(ch) = chars.next() {
                if ch == '\\' {
                    if let Some(escaped) = chars.next() {
                        item.push(escaped);
                    }
                } else if ch == '"' {
                    closed = true;
                    break;
                } else {
                    item.push(ch);
                }
            }
            if !closed {
                return Err(format!("unterminated quoted array element in {text:?}"));
            }
            items.push(item);
            if chars.peek() == Some(&',') {
                let _ = chars.next();
            }
        } else {
            let mut item = String::new();
            while let Some(&ch) = chars.peek() {
                if ch == ',' {
                    let _ = chars.next();
                    break;
                }
                item.push(ch);
                let _ = chars.next();
            }
            items.push(item);
        }
    }
    Ok(items)
}

// ---------------------------------------------------------------------------------------------------------------------
// Typed AnswerDecoders for deferred calls
// ---------------------------------------------------------------------------------------------------------------------

fn task_sent_decoder<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
) -> AnswerDecoder<Sent<TaskRunRef<In, T, E>>> {
    AnswerDecoder::new(move |outcome| {
        let (id, replayed) = match outcome {
            AppliedCommandOutcome::TaskSent { task_run_id } => (task_run_id, false),
            AppliedCommandOutcome::TaskKeyReplayed { task_run_id, .. } => (task_run_id, true),
            other => unexpected_applied("send", &other),
        };
        Sent {
            run: TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
                task_name.to_owned(),
                crate::runs::RefCodec::typed(),
            ),
            replayed,
        }
    })
}

fn task_batch_decoder<In: Value, T: Value, E: HorsiesError>(
    task_name: &'static str,
) -> AnswerDecoder<BatchSent<Sent<TaskRunRef<In, T, E>>>> {
    AnswerDecoder::new(move |outcome| match outcome {
        AppliedCommandOutcome::TaskBatchApplied { items, .. } => BatchSent {
            answers: items
                .into_iter()
                .map(|item| Sent {
                    run: TaskRunRef::of_parts(
                        TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(item.task_run_id)),
                        task_name.to_owned(),
                        crate::runs::RefCodec::typed(),
                    ),
                    replayed: item.replayed,
                })
                .collect(),
        },
        other => unexpected_applied("send_batch", &other),
    })
}

fn workflow_started_decoder<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
) -> AnswerDecoder<Started<WorkflowRunRef<In, T, E>>> {
    AnswerDecoder::new(move |outcome| {
        let (id, replayed) = match outcome {
            AppliedCommandOutcome::WorkflowStarted { workflow_run_id } => (workflow_run_id, false),
            AppliedCommandOutcome::WorkflowKeyReplayed {
                workflow_run_id, ..
            } => (workflow_run_id, true),
            other => unexpected_applied("start", &other),
        };
        Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)),
                workflow_name.to_owned(),
                version,
                crate::runs::RefCodec::typed(),
            ),
            replayed,
        }
    })
}

fn workflow_batch_decoder<In: Value, T: Value, E: HorsiesError>(
    workflow_name: &'static str,
    version: u16,
) -> AnswerDecoder<BatchSent<Started<WorkflowRunRef<In, T, E>>>> {
    AnswerDecoder::new(move |outcome| match outcome {
        AppliedCommandOutcome::WorkflowBatchApplied { items, .. } => BatchSent {
            answers: items
                .into_iter()
                .map(|item| Started {
                    run: WorkflowRunRef::of_parts(
                        WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                            item.workflow_run_id,
                        )),
                        workflow_name.to_owned(),
                        version,
                        crate::runs::RefCodec::typed(),
                    ),
                    replayed: item.replayed,
                })
                .collect(),
        },
        other => unexpected_applied("start_batch", &other),
    })
}

fn signal_decoder<R: Send + 'static>() -> AnswerDecoder<SignalSent<R>> {
    AnswerDecoder::new(move |outcome| match outcome {
        AppliedCommandOutcome::SignalSent { answer, .. } => crate::convert::signal_sent_of(answer),
        other => unexpected_applied("signal", &other),
    })
}

fn signal_or_start_decoder<In: Value, T: Value, E: HorsiesError, R: Send + 'static>(
    workflow_name: &'static str,
    version: u16,
) -> AnswerDecoder<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>> {
    AnswerDecoder::new(move |outcome| match outcome {
        AppliedCommandOutcome::RunStartedWithSignal {
            run,
            delivery,
            buffered,
            dedup_digest,
            ..
        } => {
            let delivery = crate::convert::signal_delivery_of(delivery);
            let buffered =
                matches!(delivery, crate::runs::SignalDelivery::Buffered).then_some(buffered);
            let sent = horsies_core::operations::reads::SentSignalRef {
                receiver: run,
                dedup_digest,
            };
            SignaledOrStarted {
                run: WorkflowRunRef::of_parts(
                    WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                        run.workflow_run_id,
                    )),
                    workflow_name.to_owned(),
                    version,
                    crate::runs::RefCodec::typed(),
                ),
                started: true,
                signal: SignalSent::of_core(sent, delivery, buffered),
            }
        }
        AppliedCommandOutcome::SignaledOpenRun { run, answer } => SignaledOrStarted {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                    run.workflow_run_id,
                )),
                workflow_name.to_owned(),
                version,
                crate::runs::RefCodec::typed(),
            ),
            started: false,
            signal: crate::convert::signal_sent_of(answer),
        },
        other => unexpected_applied("signal_or_start", &other),
    })
}

fn task_rerun_decoder<In, T, E>(
    source: &TaskRunRef<In, T, E>,
) -> AnswerDecoder<Sent<TaskRunRef<In, T, E>>> {
    let template = Sent {
        run: source.clone(),
        replayed: false,
    };
    AnswerDecoder::with_template(template, |tmpl, outcome| {
        let (id, replayed) = match outcome {
            AppliedCommandOutcome::TaskRerunApplied {
                new_task_run_id, ..
            } => (new_task_run_id, false),
            AppliedCommandOutcome::TaskKeyReplayed { task_run_id, .. } => (task_run_id, true),
            other => unexpected_applied("rerun", &other),
        };
        Sent {
            run: TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
                tmpl.run.task_name().to_owned(),
                tmpl.run.codec(),
            ),
            replayed,
        }
    })
}

fn workflow_rerun_decoder<In, T, E>(
    source: &WorkflowRunRef<In, T, E>,
) -> AnswerDecoder<Started<WorkflowRunRef<In, T, E>>> {
    let template = Started {
        run: source.clone(),
        replayed: false,
    };
    AnswerDecoder::with_template(template, |tmpl, outcome| {
        let (id, replayed) = match outcome {
            AppliedCommandOutcome::WorkflowRerunApplied {
                workflow_run_id, ..
            } => (workflow_run_id, false),
            AppliedCommandOutcome::WorkflowKeyReplayed {
                workflow_run_id, ..
            } => (workflow_run_id, true),
            other => unexpected_applied("rerun", &other),
        };
        Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)),
                tmpl.run.workflow_name().to_owned(),
                tmpl.run.workflow_version(),
                tmpl.run.codec(),
            ),
            replayed,
        }
    })
}

fn invalid<R: FromAnyRefusal>(err: InvalidCall) -> R {
    any_refusal_of_struct(AnyRefusal::InvalidCall(err))
}

// ---------------------------------------------------------------------------------------------------------------------
// CallerTransaction (horsies database) and OutboxTransaction (separate app database) operations
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn send_inline<C: CallerConnection, In: Value, T: Value, E: HorsiesError>(
    shared: &ClientShared,
    conn: &mut C,
    call: TaskCall<In, T, E>,
) -> Result<Sent<TaskRunRef<In, T, E>>, TransactionCallError> {
    let task_name = call.task_name();
    let request = wire::send_task_request(&shared.specs, &call, None, CallName::Send)
        .map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<SendTaskInCaller, _>(
            InCaller {
                database: CallerDatabaseWire::Horsies,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerSendAnswer::Horsies(CallerSendOutcome::Written { outcome, .. })) => {
            Ok(crate::repair::sent_of(task_name, outcome))
        }
        Ok(other) => crate::link::defect(
            "transaction.send".to_owned(),
            format!("unkeyed horsies-database send returned deferred answer: {other:?}"),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn send_deferred<C: CallerConnection, In: Value, T: Value, E: HorsiesError>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    call: TaskCall<In, T, E>,
    key: Option<Once>,
) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
    let task_name = call.task_name();
    let request = wire::send_task_request(&shared.specs, &call, key.as_ref(), CallName::Send)
        .map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<SendTaskInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerSendAnswer::Horsies(CallerSendOutcome::Deferred { call, .. }))
        | Ok(CallerSendAnswer::Queued { call }) => Ok(DeferredCall::of_parts(
            deferred_text(&call),
            task_sent_decoder(task_name),
        )),
        Ok(CallerSendAnswer::Horsies(CallerSendOutcome::Written { call, .. })) => Ok(
            DeferredCall::of_parts(deferred_text(&call), task_sent_decoder(task_name)),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn start_deferred<C: CallerConnection, In: Value, T: Value, E: HorsiesError>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    call: WorkflowCall<In, T, E>,
    key: Option<Once>,
) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
    let workflow_name = call.workflow_name();
    let version = call.workflow_version();
    let request = wire::start_workflow_request(&shared.specs, &call, key.as_ref(), CallName::Start)
        .map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<StartWorkflowInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(HeldCallAnswer::SameDatabase { call, .. }) | Ok(HeldCallAnswer::AppOutbox { call }) => {
            Ok(DeferredCall::of_parts(
                deferred_text(&call),
                workflow_started_decoder(workflow_name, version),
            ))
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn signal_deferred<C: CallerConnection, In, T, E, P: Value, R: Send + 'static>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    run: &WorkflowRunRef<In, T, E>,
    signal: SignalCall<P, R>,
) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> {
    let request =
        wire::signal_workflow_request(run, signal).map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<SignalWorkflowInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(SignalInCallerAnswer::Held(held)) => Ok(DeferredCall::of_parts(
            deferred_text(&held.call),
            signal_decoder(),
        )),
        Ok(SignalInCallerAnswer::Outboxed { call }) => Ok(DeferredCall::of_parts(
            deferred_text(&call),
            signal_decoder(),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn signal_or_start_deferred<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: HorsiesError,
    P: Value,
    R: Send + 'static,
>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    call: WorkflowCall<In, T, E>,
    key: Once,
    signal: SignalCall<P, R>,
) -> Result<
    DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
    TransactionCallError,
> {
    let workflow_name = call.workflow_name();
    let version = call.workflow_version();
    let request = wire::signal_or_start_request(&shared.specs, &call, &key, signal)
        .map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<SignalOrStartWorkflowInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(HeldCallAnswer::SameDatabase { call, .. }) | Ok(HeldCallAnswer::AppOutbox { call }) => {
            Ok(DeferredCall::of_parts(
                deferred_text(&call),
                signal_or_start_decoder(workflow_name, version),
            ))
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn rerun_task_inline<C: CallerConnection, In, T, E>(
    shared: &ClientShared,
    conn: &mut C,
    source: &TaskRunRef<In, T, E>,
    reason: &str,
) -> Result<Sent<TaskRunRef<In, T, E>>, TaskTransactionRerunError> {
    let request = wire::rerun_task_request(source, None, reason)
        .map_err(invalid::<TaskTransactionRerunError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<RerunTaskRunInCaller, _>(
            InCaller {
                database: CallerDatabaseWire::Horsies,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerRerunAnswer::Horsies(CallerRerunOutcome::Written { outcome, .. })) => {
            let (id, replayed) = match outcome {
                horsies_core::operations::sends::task_send::SendItemOutcome::Sent {
                    task_run_id,
                    ..
                } => (task_run_id, false),
                horsies_core::operations::sends::task_send::SendItemOutcome::Replayed {
                    task_run_id,
                    ..
                } => (task_run_id, true),
            };
            Ok(Sent {
                run: TaskRunRef::of_parts(
                    TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
                    source.task_name().to_owned(),
                    source.codec(),
                ),
                replayed,
            })
        }
        Ok(other) => crate::link::defect(
            "transaction.rerun".to_owned(),
            format!("unkeyed horsies-database task rerun returned non-inline answer: {other:?}"),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn rerun_task_deferred<C: CallerConnection, In, T, E>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    source: &TaskRunRef<In, T, E>,
    key: Option<Once>,
    reason: &str,
) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
    let request = wire::rerun_task_request(source, key.as_ref(), reason)
        .map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<RerunTaskRunInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerRerunAnswer::Horsies(CallerRerunOutcome::Deferred { call, .. }))
        | Ok(CallerRerunAnswer::Horsies(CallerRerunOutcome::Written { call, .. }))
        | Ok(CallerRerunAnswer::Queued { call, .. }) => Ok(DeferredCall::of_parts(
            deferred_text(&call),
            task_rerun_decoder(source),
        )),
        Ok(CallerRerunAnswer::Horsies(CallerRerunOutcome::Refused(refused))) => {
            crate::link::defect(
                "transaction.rerun".to_owned(),
                format!("task rerun in caller returned Refused inside Ok answer: {refused:?}"),
            )
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn rerun_workflow_inline<C: CallerConnection, In, T, E>(
    shared: &ClientShared,
    conn: &mut C,
    source: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<Started<WorkflowRunRef<In, T, E>>, WorkflowTransactionRerunError> {
    let request = wire::rerun_workflow_request(source, None, reason)
        .map_err(invalid::<WorkflowTransactionRerunError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<RerunWorkflowRunInCaller, _>(
            InCaller {
                database: CallerDatabaseWire::Horsies,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerWorkflowRerunOutcome::Written {
            workflow_run_id, ..
        }) => Ok(Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(workflow_run_id)),
                source.workflow_name().to_owned(),
                source.workflow_version(),
                source.codec(),
            ),
            replayed: false,
        }),
        Ok(other) => crate::link::defect(
            "transaction.rerun".to_owned(),
            format!(
                "unkeyed horsies-database workflow rerun returned non-inline answer: {other:?}"
            ),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn rerun_workflow_deferred<C: CallerConnection, In, T, E>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    source: &WorkflowRunRef<In, T, E>,
    key: Option<Once>,
    reason: &str,
) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
    let request = wire::rerun_workflow_request(source, key.as_ref(), reason)
        .map_err(invalid::<TransactionCallError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<RerunWorkflowRunInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerWorkflowRerunOutcome::Held { call, .. })
        | Ok(CallerWorkflowRerunOutcome::Deferred { call })
        | Ok(CallerWorkflowRerunOutcome::Written { call, .. }) => Ok(DeferredCall::of_parts(
            deferred_text(&call),
            workflow_rerun_decoder(source),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn send_batch_horsies<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: HorsiesError,
>(
    shared: &ClientShared,
    conn: &mut C,
    items: Vec<BatchItem<TaskCall<In, T, E>>>,
) -> Result<TransactionBatch<Sent<TaskRunRef<In, T, E>>>, TransactionBatchError> {
    let task_name = items
        .first()
        .map(|item| item.call().task_name())
        .unwrap_or("");
    let pairs: Vec<_> = items.iter().map(|item| (item.call(), item.key())).collect();
    let request = wire::send_task_batch_request(&shared.specs, &pairs)
        .map_err(invalid::<TransactionBatchError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<SendTaskBatchInCaller, _>(
            InCaller {
                database: CallerDatabaseWire::Horsies,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerBatchAnswer::Horsies(CallerBatchOutcome::Written { answer, .. })) => {
            Ok(TransactionBatch::Written(BatchSent {
                answers: answer
                    .items
                    .into_iter()
                    .map(|item| crate::repair::sent_of(task_name, item))
                    .collect(),
            }))
        }
        Ok(CallerBatchAnswer::Horsies(CallerBatchOutcome::Deferred { call, .. }))
        | Ok(CallerBatchAnswer::Queued { call }) => Ok(TransactionBatch::Deferred(
            DeferredCall::of_parts(deferred_text(&call), task_batch_decoder(task_name)),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn send_batch_outbox<C: CallerConnection, In: Value, T: Value, E: HorsiesError>(
    shared: &ClientShared,
    conn: &mut C,
    app_database: &str,
    items: Vec<BatchItem<TaskCall<In, T, E>>>,
) -> Result<DeferredCall<BatchSent<Sent<TaskRunRef<In, T, E>>>>, TransactionBatchError> {
    let task_name = items
        .first()
        .map(|item| item.call().task_name())
        .unwrap_or("");
    let pairs: Vec<_> = items.iter().map(|item| (item.call(), item.key())).collect();
    let request = wire::send_task_batch_request(&shared.specs, &pairs)
        .map_err(invalid::<TransactionBatchError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<SendTaskBatchInCaller, _>(
            InCaller {
                database: CallerDatabaseWire::App(app_database.to_owned()),
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(CallerBatchAnswer::Queued { call })
        | Ok(CallerBatchAnswer::Horsies(CallerBatchOutcome::Deferred { call, .. }))
        | Ok(CallerBatchAnswer::Horsies(CallerBatchOutcome::Written { call, .. })) => Ok(
            DeferredCall::of_parts(deferred_text(&call), task_batch_decoder(task_name)),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn start_batch_deferred<
    C: CallerConnection,
    In: Value,
    T: Value,
    E: HorsiesError,
>(
    shared: &ClientShared,
    conn: &mut C,
    database: CallerDatabaseWire,
    items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError> {
    let workflow_name = items
        .first()
        .map(|item| item.call().workflow_name())
        .unwrap_or("");
    let version = items
        .first()
        .map(|item| item.call().workflow_version())
        .unwrap_or(0);
    let pairs: Vec<_> = items.iter().map(|item| (item.call(), item.key())).collect();
    let request = wire::start_workflow_batch_request(&shared.specs, &pairs)
        .map_err(invalid::<TransactionBatchError>)?;
    let mut adapter = ConnectionAdapter(conn);
    match shared
        .link
        .run_caller::<StartWorkflowBatchInCaller, _>(
            InCaller {
                database,
                call: request,
            },
            &mut adapter,
        )
        .await
    {
        Ok(HeldCallAnswer::SameDatabase { call, .. }) | Ok(HeldCallAnswer::AppOutbox { call }) => {
            Ok(DeferredCall::of_parts(
                deferred_text(&call),
                workflow_batch_decoder(workflow_name, version),
            ))
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}
