//! The facts of a run that refused a signal.
//!
//! Two refusals name a fact that the refusal itself does not carry: a signal
//! to an ended run names the run's idempotency key, and a signal to a run of
//! another definition names the workflow that the run belongs to. The live
//! path and the stored answer of a held signal read them here, once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::outbox::DeferredRunEntry;
use crate::broker::workflow_reads::{
    locate_workflow_run, WorkflowReadOutcome, WorkflowRunLocation,
};
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use crate::db::{CorePool, IsolationLevel, ParameterType, TypedStatement};
use crate::refusal::{KeyText, KeyTextRefused, RunKey};
use crate::workflow_engine::signals::workflow_run_leaves_in;

static READ_REFUSED_RUN_CHECKOUT: TypedStatement =
    TypedStatement::new("signal_read_refused_run_checkout", "SELECT 1", &[]);

/// What the refused run says about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusedRunFacts {
    /// The name of the workflow that the run belongs to.
    pub workflow_name: String,
    /// The idempotency key of the run.
    pub run_key: RunKey,
}

/// Why the facts of the refused run were not read.
#[derive(Debug, thiserror::Error)]
pub enum RefusedRunReadError {
    /// The read statement failed.
    #[error(transparent)]
    Broker(#[from] BrokerError),
    /// The run row is gone: its leaf was dropped between the refusal and the read.
    #[error("workflow run {workflow_run_id} is gone since the refusal")]
    RunGone { workflow_run_id: Uuid },
    /// The stored key text did not decode: the codec refused it or its key was erased.
    #[error("the stored key text of workflow run {workflow_run_id} did not decode: {cause}")]
    KeyTextUndecodable {
        workflow_run_id: Uuid,
        cause: ValueCodecError,
    },
    /// The decoded key text is not text of a valid key.
    #[error("the stored key text of workflow run {workflow_run_id} is not a valid key: {cause}")]
    KeyTextInvalid {
        workflow_run_id: Uuid,
        cause: KeyTextRefused,
    },
}

impl From<RowDecodeError> for RefusedRunReadError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

/// The location of the refused run `workflow_run_id`, for the entry `receiving`
/// of the deferred call that the run refused. An entry in a class names the
/// class of the run. A target that the call did not find has no class: the run
/// is located by its id.
///
/// Reads only. Errors: [`RefusedRunReadError::RunGone`] for a run that no class
/// holds any more; [`RefusedRunReadError::Broker`] for a failed read.
pub(crate) async fn location_of_refused_run(
    pool: &CorePool,
    log: StatementLog,
    receiving: &DeferredRunEntry,
    workflow_run_id: Uuid,
) -> Result<WorkflowRunLocation, RefusedRunReadError> {
    match receiving {
        DeferredRunEntry::InClass {
            retention_class_id, ..
        } => Ok(WorkflowRunLocation {
            workflow_run_id,
            retention_class_id: *retention_class_id,
        }),
        DeferredRunEntry::NotYetFound { .. } => {
            match locate_workflow_run(pool, log, workflow_run_id)
                .await
                .map_err(|error| RefusedRunReadError::Broker(error.into_broker()))?
            {
                WorkflowReadOutcome::Found(location) => Ok(location),
                WorkflowReadOutcome::Absent(_) => {
                    Err(RefusedRunReadError::RunGone { workflow_run_id })
                }
            }
        }
    }
}

/// Reads the workflow name and the key of the run at `location`, in one
/// short read-only transaction.
///
/// Writes nothing. Errors: [`RefusedRunReadError`].
pub(crate) async fn read_refused_run_facts(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    location: WorkflowRunLocation,
) -> Result<RefusedRunFacts, RefusedRunReadError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_REFUSED_RUN_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let leaves = workflow_run_leaves_in(&mut tx, log, location, deadline).await?;
    let Some(leaves) = leaves else {
        roll_back(tx, deadline).await?;
        return Err(RefusedRunReadError::RunGone {
            workflow_run_id: location.workflow_run_id,
        });
    };
    let sql = format!(
        "SELECT wf.name AS workflow_name, w.key_text \
         FROM horsies.{} w \
         JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE w.id = $1 AND w.retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        &mut tx,
        log,
        "signal_read_refused_run",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    roll_back(tx, deadline).await?;
    let Some(row) = first_row(rows) else {
        return Err(RefusedRunReadError::RunGone {
            workflow_run_id: location.workflow_run_id,
        });
    };
    let column_error = |column: &'static str| {
        move |cause| RowDecodeError::Column {
            statement: "signal_read_refused_run",
            column,
            cause,
        }
    };
    let workflow_name: String = row
        .try_get("workflow_name")
        .map_err(column_error("workflow_name"))?;
    let key_text: Option<Vec<u8>> = row.try_get("key_text").map_err(column_error("key_text"))?;
    let run_key = decode_run_key(codec, location.workflow_run_id, key_text)?;
    Ok(RefusedRunFacts {
        workflow_name,
        run_key,
    })
}

/// The key of a run from its stored key text (`None`: the run has no key). A
/// key that the erasure of its run tree destroyed is [`RunKey::Erased`].
fn decode_run_key(
    codec: Option<&dyn ValueCodec>,
    workflow_run_id: Uuid,
    stored: Option<Vec<u8>>,
) -> Result<RunKey, RefusedRunReadError> {
    let Some(stored) = stored else {
        return Ok(RunKey::Unkeyed);
    };
    let context = CodecContext::new(CodecRole::KeyText, CodecRoot::workflow_run(workflow_run_id));
    let plain = match decode_stored_bytes(codec, &stored, &context) {
        Ok(plain) => plain,
        Err(ValueCodecError::Erased(_)) => return Ok(RunKey::Erased),
        Err(cause) => {
            return Err(RefusedRunReadError::KeyTextUndecodable {
                workflow_run_id,
                cause,
            })
        }
    };
    let text = String::from_utf8(plain).map_err(|_| RefusedRunReadError::KeyTextInvalid {
        workflow_run_id,
        cause: KeyTextRefused::Empty,
    })?;
    let key = KeyText::new(text).map_err(|cause| RefusedRunReadError::KeyTextInvalid {
        workflow_run_id,
        cause,
    })?;
    Ok(RunKey::Keyed(key))
}
