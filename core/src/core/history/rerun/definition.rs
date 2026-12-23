//! What the task of a rerun's source registers now.
//!
//! The new run of a rerun is a run of the definition of now, as every new task
//! run is: it goes to the queue of the task with the priority of that queue,
//! and it has the attempts and the run limit of the task. The source gives the
//! input, the retention class and the chain.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, first_row, query_in, StatementLog};
use crate::broker::enqueue_task::SendTaskError;
use crate::broker::error::BrokerError;
use crate::broker::registries::TaskKind;
use crate::core::codec::object_members;
use crate::core::history::enqueue::{DeclaredRunLimitBinding, RunLimitKeying};
use crate::core::history::identity::key_text::canonical_key_text;
use crate::core::history::reads::TaskRunRecord;
use crate::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use crate::worker::retry::stored_max_retries;
use crate::workflow_engine::limit_keying::{RegisteredLimitColumns, RegisteredRunLimit};

use super::steps::{TaskRerunError, TaskRerunRequest};

/// The registration of the task `$1`, with the priority of the queue `$2`, or
/// of the queue of the task when `$2` is NULL.
static READ_RERUN_DEFINITION: TypedStatement = TypedStatement::new(
    "rerun_read_definition",
    "SELECT t.kind, q.priority AS queue_priority, o.options AS task_options, \
            t.run_limit_id, t.run_limit_scope, l.name AS run_limit_name, \
            l.key_field AS run_limit_key_field \
     FROM horsies.horsies_task_names t \
     JOIN horsies.horsies_task_options o ON o.options_id = t.options_id \
     LEFT JOIN horsies.horsies_queues q \
       ON CASE WHEN $2::text IS NULL THEN q.queue_id = t.queue_id ELSE q.name = $2 END \
     LEFT JOIN horsies.horsies_run_limits l ON l.run_limit_id = t.run_limit_id \
     WHERE t.name = $1",
    &[ParameterType::Text, ParameterType::Text],
);

/// What the task of a source gives the new run of its rerun.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunDefinition {
    /// The priority of the queue that the new run goes to.
    pub(crate) queue_priority: i16,
    pub(crate) max_attempts: i16,
    pub(crate) run_limit: Option<RegisteredRunLimit>,
}

/// Reads what the task of `source` registers now, in the open transaction `tx`.
///
/// Errors: the refusals of a send of a task that is not registered or that has
/// no queue, or to a queue that is not registered; a failed read (`tx` is then
/// aborted); a stored row outside its contract.
pub(crate) async fn read_rerun_definition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    source: &TaskRunRecord,
    request: &TaskRerunRequest,
    deadline: WorkDeadline,
) -> Result<RerunDefinition, TaskRerunError> {
    let task_name = source.task_name.clone();
    let queue_name = request.queue_override.clone();
    let read = READ_RERUN_DEFINITION
        .bind()
        .value(&task_name)
        .value(&queue_name)
        .finish();
    let rows = query_in(tx, log, &read, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(TaskRerunError::Send(SendTaskError::TaskNotRegistered {
            item_index: 0,
            task_name,
        }));
    };
    let queue_priority: Option<i16> =
        column(&row, &READ_RERUN_DEFINITION, "queue_priority").map_err(BrokerError::from)?;
    let queue_priority = match (task_kind_of(&row, &task_name)?, queue_priority, queue_name) {
        (TaskKind::DatabaseStep, _, _) | (TaskKind::Queued, None, None) => {
            return Err(TaskRerunError::Send(SendTaskError::TaskNotQueued {
                item_index: 0,
                task_name,
            }));
        }
        (TaskKind::Queued, None, Some(queue_name)) => {
            return Err(TaskRerunError::Send(SendTaskError::QueueNotRegistered {
                item_index: 0,
                queue_name,
            }));
        }
        (TaskKind::Queued, Some(priority), _) => priority,
    };
    Ok(RerunDefinition {
        queue_priority,
        max_attempts: max_attempts_of(&row, &task_name)?,
        run_limit: run_limit_of(&row, &task_name)?,
    })
}

fn subject(task_name: &str) -> String {
    format!("task {task_name:?}")
}

fn task_kind_of(row: &Row, task_name: &str) -> Result<TaskKind, BrokerError> {
    let kind: i16 = column(row, &READ_RERUN_DEFINITION, "kind")?;
    TaskKind::from_i16(kind).map_err(|_outside| {
        ContractBreach::outside_its_set(subject(task_name), "kind", kind).into()
    })
}

fn max_attempts_of(row: &Row, task_name: &str) -> Result<i16, BrokerError> {
    let options_of = || format!("the options of {}", subject(task_name));
    let options: Vec<u8> = column(row, &READ_RERUN_DEFINITION, "task_options")?;
    let text = std::str::from_utf8(&options)
        .map_err(|cause| ContractBreach::does_not_decode(options_of(), cause))?;
    let retries = stored_max_retries(Some(text))
        .map_err(|cause| ContractBreach::does_not_decode(options_of(), cause))?;
    let attempts = i64::from(retries).saturating_add(1);
    i16::try_from(attempts).map_err(|_above| {
        let what = format!("they allow {attempts} attempts, above the stored maximum");
        ContractBreach::impossible(options_of(), what).into()
    })
}

fn run_limit_of(row: &Row, task_name: &str) -> Result<Option<RegisteredRunLimit>, BrokerError> {
    let statement = &READ_RERUN_DEFINITION;
    let name: Option<String> = column(row, statement, "run_limit_name")?;
    let key_field: Option<String> = column(row, statement, "run_limit_key_field")?;
    let columns = RegisteredLimitColumns {
        run_limit_id: column(row, statement, "run_limit_id")?,
        scope: column(row, statement, "run_limit_scope")?,
        name: name.as_deref(),
        key_field: key_field.as_deref(),
    };
    Ok(RegisteredRunLimit::of_columns(
        &subject(task_name),
        columns,
    )?)
}

/// Where the input of the new run comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RerunInput<'a> {
    /// The plain input of the source.
    OfSource(&'a [u8]),
    /// The plain input that the request gives.
    Replaced(&'a [u8]),
}

/// The run limit of the new run of a rerun of `source`, with its key: the one
/// that its task registers now. Pure.
///
/// - A whole limit has its one key.
/// - A limit keyed by the creating run counts the issuer of the rerun, which
///   is no run.
/// - A limit keyed by an input field that the source holds keeps the key of the
///   source. Another limit, or another input, takes the key from the input.
///
/// Errors: [`SendTaskError::RunLimitOfDefinitionDiffers`] for an input that
/// holds no key for the key field of now;
/// [`TaskRerunError::CorruptCommandRecord`] for a source that holds the limit
/// and no key.
pub(super) fn rerun_run_limit(
    registered: Option<&RegisteredRunLimit>,
    source: &TaskRunRecord,
    input: RerunInput<'_>,
) -> Result<Option<DeclaredRunLimitBinding>, TaskRerunError> {
    let Some(registered) = registered else {
        return Ok(None);
    };
    let name = registered.limit_name.clone();
    let key_field = match &registered.keying {
        RunLimitKeying::WholeLimit => return Ok(Some(DeclaredRunLimitBinding::whole(name))),
        RunLimitKeying::CreatingRun => {
            return Ok(Some(DeclaredRunLimitBinding::creating_run(name, None)))
        }
        RunLimitKeying::InputField { key_field } => key_field,
    };
    let source_holds_it = source.run_limit_id == Some(registered.run_limit_id);
    match (input, source_holds_it) {
        (RerunInput::OfSource(_), true) => {
            let limit_key_digest =
                source
                    .limit_key_digest
                    .ok_or_else(|| TaskRerunError::CorruptCommandRecord {
                        reason: format!(
                            "the source of a rerun holds no key of the input-field run limit \
                             `{name}`"
                        ),
                    })?;
            Ok(Some(DeclaredRunLimitBinding {
                limit_name: name,
                keying: registered.keying.clone(),
                limit_key_digest,
            }))
        }
        (RerunInput::OfSource(plain), false) | (RerunInput::Replaced(plain), _) => {
            let key_value = key_value_of(plain, key_field).ok_or_else(|| {
                TaskRerunError::Send(SendTaskError::RunLimitOfDefinitionDiffers {
                    item_index: 0,
                    task_name: source.task_name.clone(),
                })
            })?;
            Ok(Some(DeclaredRunLimitBinding::input_field(
                name, key_field, &key_value,
            )))
        }
    }
}

/// The canonical text of the top-level field `key_field` of the JSON text
/// `plain`; none for an input with no such field, or with a value that is no
/// key. Pure.
fn key_value_of(plain: &[u8], key_field: &str) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(plain).ok()?;
    let members = object_members(text).ok()?;
    let (_, value) = members.iter().find(|(name, _)| name == key_field)?;
    let key = canonical_key_text(value.as_bytes()).ok()?;
    Some(key.as_bytes().to_vec())
}
