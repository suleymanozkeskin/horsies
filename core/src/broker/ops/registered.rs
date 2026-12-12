//! The registered versions of one workflow (`registered_workflow`).
//!
//! Reads `horsies_workflows`, `horsies_workflow_versions` and `horsies_queues`.
//! A workflow with no registered version cannot exist (a workflow row is
//! written with its first version), so "no such workflow" and "no such
//! version" are distinct answers of a read of a name that is not stored.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::{ExecutionMode, WorkflowForm};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::db::{CorePool, ParameterType, TypedStatement};

static READ_REGISTERED_WORKFLOW: TypedStatement = TypedStatement::new(
    "ops_read_registered_workflow",
    "SELECT wf.form, v.version, q.name AS queue_name, v.execution_mode, v.registered_at \
     FROM horsies.horsies_workflows wf \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_id = wf.workflow_id \
     JOIN horsies.horsies_queues q ON q.queue_id = v.wake_up_queue_id \
     WHERE wf.name = $1 AND ($2::smallint IS NULL OR v.version = $2) \
     ORDER BY v.version",
    &[ParameterType::Text, ParameterType::Int2],
);

static WORKFLOW_EXISTS: TypedStatement = TypedStatement::new(
    "ops_registered_workflow_exists",
    "SELECT 1 AS present FROM horsies.horsies_workflows WHERE name = $1",
    &[ParameterType::Text],
);

/// One registered version of a workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredVersion {
    pub version: i16,
    /// The queue of the wake-ups of the version.
    pub queue: String,
    pub execution: ExecutionMode,
    /// The database time of the registration that wrote the version.
    pub registered_at: DateTime<Utc>,
}

/// The versions of one registered workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredWorkflow {
    pub name: String,
    pub form: WorkflowForm,
    /// The asked version, or every version, by version.
    pub versions: Vec<RegisteredVersion>,
}

/// The answer of [`read_registered_workflow`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegisteredWorkflowRead {
    Found(RegisteredWorkflow),
    /// No workflow of this name is registered.
    NoSuchWorkflow {
        name: String,
    },
    /// The workflow is registered, with no version `version`.
    NoSuchVersion {
        name: String,
        version: i16,
    },
}

/// Why the read failed.
#[derive(Debug, thiserror::Error)]
pub enum RegisteredWorkflowError {
    #[error(
        "workflow name must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes, got {actual_bytes}"
    )]
    InvalidName { actual_bytes: usize },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl RegisteredWorkflowError {
    /// The closed invalid-call code of a refusal of the caller's input.
    pub const fn invalid_call_code(&self) -> Option<InvalidCallCode> {
        match self {
            Self::InvalidName { .. } => Some(InvalidCallCode::TextSizeOutOfRange),
            Self::Broker(_) => None,
        }
    }
}

/// Reads the registered versions of `name`: all of them, or only `version`.
///
/// Errors: [`RegisteredWorkflowError`]. Writes nothing.
pub async fn read_registered_workflow(
    pool: &CorePool,
    log: StatementLog,
    name: &str,
    version: Option<i16>,
) -> Result<RegisteredWorkflowRead, RegisteredWorkflowError> {
    if name.is_empty() || name.len() > DEFINITION_NAME_MAX_BYTES {
        return Err(RegisteredWorkflowError::InvalidName {
            actual_bytes: name.len(),
        });
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_REGISTERED_WORKFLOW, deadline).await?;
    let text = name.to_owned();
    let read = READ_REGISTERED_WORKFLOW
        .bind()
        .value(&text)
        .value(&version)
        .finish();
    let rows = query_on(&mut conn, log, &read, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(first) = rows.first() else {
        let probe = WORKFLOW_EXISTS.bind().value(&text).finish();
        let exists = query_on(&mut conn, log, &probe, deadline)
            .await
            .map_err(BrokerError::from)?;
        return Ok(match (exists.is_empty(), version) {
            (false, Some(version)) => RegisteredWorkflowRead::NoSuchVersion {
                name: text,
                version,
            },
            (true, _) | (false, None) => RegisteredWorkflowRead::NoSuchWorkflow { name: text },
        });
    };
    let form_code: i16 =
        column(first, &READ_REGISTERED_WORKFLOW, "form").map_err(BrokerError::from)?;
    let form = WorkflowForm::from_i16(form_code).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: READ_REGISTERED_WORKFLOW.name(),
            reason: format!("workflow {text}: {cause}"),
        })
    })?;
    let mut versions = Vec::with_capacity(rows.len());
    for row in &rows {
        let mode_code: i16 =
            column(row, &READ_REGISTERED_WORKFLOW, "execution_mode").map_err(BrokerError::from)?;
        let execution = ExecutionMode::from_i16(mode_code).map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: READ_REGISTERED_WORKFLOW.name(),
                reason: format!("workflow {text}: {cause}"),
            })
        })?;
        versions.push(RegisteredVersion {
            version: column(row, &READ_REGISTERED_WORKFLOW, "version")
                .map_err(BrokerError::from)?,
            queue: column(row, &READ_REGISTERED_WORKFLOW, "queue_name")
                .map_err(BrokerError::from)?,
            execution,
            registered_at: column(row, &READ_REGISTERED_WORKFLOW, "registered_at")
                .map_err(BrokerError::from)?,
        });
    }
    Ok(RegisteredWorkflowRead::Found(RegisteredWorkflow {
        name: text,
        form,
        versions,
    }))
}
