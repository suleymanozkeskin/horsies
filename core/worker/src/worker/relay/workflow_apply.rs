//! The relay's apply of a held workflow start (caller command kind 1), a
//! held start batch (kind 6) and a held workflow rerun (kind 8: a root start
//! with the rerun lineage), inside the relay's engine transaction that holds
//! the caller command row. A rerun's source was read before the caller's
//! statements and had ended; an ended run never changes, so the apply does
//! not read it again.
//!
//! The starts run the root start path in [`StartMode::Repeat`] (a held command
//! can sit queued past the clock skew bound; admission by range stays), under
//! a savepoint: a refusal rolls back to it and the row stores the refusal; an
//! id range that is not open rolls back to it too, and the `run_ranges` module
//! gets the range back; a database failure returns to the relay pass, which
//! applies one rule to every caller command kind.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::call_time::fix_start;
use super::run_ranges::{run_of_start, RangeNotOpen};
use super::{
    take_back_apply, InnerTxApplyResult, RelayError, RELEASE_SAVEPOINT_RELAY_APPLY,
    ROLLBACK_SAVEPOINT_RELAY_APPLY, SAVEPOINT_RELAY_APPLY,
};
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_operations::client_calls::refusal_of::stored_code::{
    stored_refusal_code_of, StoredRefusalCode,
};
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::core_rows::{column, query_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::{
    decode_held_workflow_payload, decode_workflow_rerun_payload, encode_workflow_applied_answer,
    encode_workflow_rerun_answer, CallRefusedAtApply, HeldCallOrigin, HeldWorkflowKind,
};
use perennial_core_store::workflow_engine::start_statement::{
    apply_start_items_with_lineage_on_tx, StartMode, StartWorkflowError,
};

static READ_WORKFLOW_FORM_BY_NAME: TypedStatement = TypedStatement::new(
    "relay_read_workflow_form_by_name",
    "SELECT form FROM perennial.perennial_workflows WHERE name = $1",
    &[ParameterType::Text],
);

/// How the relay treats a start that did not apply.
pub(super) enum StartApplyFailure {
    /// A refusal that the command row stores.
    Refused(CallRefusedAtApply),
    /// The id range of a run of the command does not take the run: the
    /// `run_ranges` module gets the range back.
    RangeNotOpen(RangeNotOpen),
    /// The database failed the apply: the relay pass applies its one rule.
    Database(BrokerError),
}

/// Applies one held workflow command of `kind` with its payload.
pub(super) async fn apply_held_workflow_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    kind: HeldWorkflowKind,
    payload: &[u8],
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    let Ok((mut command, origin)) = decode_held_workflow_payload(kind, payload) else {
        return Ok(InnerTxApplyResult::Refused(
            CallRefusedAtApply::PayloadMalformed,
        ));
    };
    apply_held_workflow_items(tx, log, kind, command.items_mut(), origin, deadline).await
}

/// Applies prepared workflow start items of `kind` (the decoded held command,
/// or the items that the relay resolved from an outbox row's names).
pub(super) async fn apply_held_workflow_items(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    kind: HeldWorkflowKind,
    items: &mut [perennial_core_store::workflow_engine::start::PreparedWorkflowStart],
    origin: HeldCallOrigin,
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    items.iter_mut().for_each(fix_start);
    log.log_script(&SAVEPOINT_RELAY_APPLY);
    tx.run_script(&SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;
    let applied = apply_start_items_with_lineage_on_tx(
        tx,
        log,
        items,
        origin.start_lineage(),
        StartMode::Repeat,
        deadline,
    )
    .await;
    match applied {
        Ok(applied) => {
            release_savepoint(tx, log, deadline).await?;
            let (answer_code, answer_detail) =
                encode_workflow_applied_answer(kind, &applied.answer)?;
            Ok(InnerTxApplyResult::Applied {
                answer_code,
                answer_detail,
                poke_notices: applied.owes_notices(),
            })
        }
        Err(error) => match classify_start_failure(error) {
            StartApplyFailure::Refused(refusal) => {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                release_savepoint(tx, log, deadline).await?;
                Ok(InnerTxApplyResult::Refused(refusal))
            }
            StartApplyFailure::RangeNotOpen(not_open) => {
                take_back_apply(tx, log, deadline).await?;
                Ok(not_open.into_result(items.iter().map(run_of_start).collect()))
            }
            StartApplyFailure::Database(error) => Err(RelayError::Broker(error)),
        },
    }
}

/// Applies one held workflow rerun (kind 8) with its payload: the root start
/// of the new run with the rerun lineage, in the start's repeat mode, under
/// the savepoint of every apply.
pub(super) async fn apply_held_workflow_rerun(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    payload: &[u8],
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    let Ok((mut command, origin)) = decode_workflow_rerun_payload(payload) else {
        return Ok(InnerTxApplyResult::Refused(
            CallRefusedAtApply::PayloadMalformed,
        ));
    };
    apply_workflow_rerun_command(tx, log, &mut command, origin, None, deadline).await
}

/// Applies one prepared workflow rerun command (the decoded held command, or
/// the command that the relay resolved from an outbox row's names).
pub(super) async fn apply_workflow_rerun_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &mut perennial_core_store::broker::outbox::WorkflowRerunCommand,
    origin: HeldCallOrigin,
    source_form: Option<WorkflowForm>,
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    fix_start(&mut command.start);
    let lineage = origin.rerun_start_lineage(
        command.source.workflow_run_id,
        command.rerun_root_workflow_run_id,
    );
    log.log_script(&SAVEPOINT_RELAY_APPLY);
    tx.run_script(&SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;
    let items = std::slice::from_ref(&command.start);
    let applied =
        apply_start_items_with_lineage_on_tx(tx, log, items, lineage, StartMode::Repeat, deadline)
            .await;
    match applied {
        Ok(applied) => {
            release_savepoint(tx, log, deadline).await?;
            let Some(outcome) = applied.answer.items.first() else {
                panic!(
                    "the relay's apply of workflow rerun {} returned no item outcome",
                    command.start.workflow_run_id
                );
            };
            let form = match outcome {
                perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Started {
                    form,
                    ..
                } => *form,
                perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Replayed {
                    ..
                } => match source_form {
                    Some(form) => form,
                    None => {
                        read_workflow_form_by_name(tx, log, &command.start.workflow_name, deadline)
                            .await?
                    }
                },
            };
            let (answer_code, answer_detail) =
                encode_workflow_rerun_answer(command, outcome, form)?;
            Ok(InnerTxApplyResult::Applied {
                answer_code,
                answer_detail,
                poke_notices: applied.owes_notices(),
            })
        }
        Err(error) => match classify_start_failure(error) {
            StartApplyFailure::Refused(refusal) => {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                release_savepoint(tx, log, deadline).await?;
                Ok(InnerTxApplyResult::Refused(refusal))
            }
            StartApplyFailure::RangeNotOpen(not_open) => {
                take_back_apply(tx, log, deadline).await?;
                Ok(not_open.into_result(vec![run_of_start(&command.start)]))
            }
            StartApplyFailure::Database(error) => Err(RelayError::Broker(error)),
        },
    }
}

async fn read_workflow_form_by_name(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_name: &str,
    deadline: WorkDeadline,
) -> Result<WorkflowForm, RelayError> {
    let owned_name = workflow_name.to_owned();
    let statement = READ_WORKFLOW_FORM_BY_NAME
        .bind()
        .value(&owned_name)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(|error| RelayError::Broker(BrokerError::from(error)))?;
    let Some(row) = rows.first() else {
        return Err(RelayError::Broker(BrokerError::RowDecode(
            perennial_core_db::db::row_decode::RowDecodeError::Shape {
                statement: READ_WORKFLOW_FORM_BY_NAME.name(),
                reason: format!("workflow {workflow_name:?} has no registered form"),
            },
        )));
    };
    let code: i16 = column(row, &READ_WORKFLOW_FORM_BY_NAME, "form")
        .map_err(|error| RelayError::Broker(BrokerError::from(error)))?;
    WorkflowForm::from_i16(code).map_err(|error| {
        RelayError::Broker(BrokerError::RowDecode(
            perennial_core_db::db::row_decode::RowDecodeError::Shape {
                statement: READ_WORKFLOW_FORM_BY_NAME.name(),
                reason: error.to_string(),
            },
        ))
    })
}

async fn release_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), RelayError> {
    log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
    tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

fn index(item_index: usize) -> u32 {
    u32::try_from(item_index).unwrap_or(u32::MAX)
}

/// A refusal of the start that the command row stores, an id range that is not
/// open, or a database failure. Pure.
///
/// Panics on `OutcomeUnknown`: the apply runs in the relay's own uncommitted
/// transaction, so the start path never commits and never meets a lost commit
/// reply.
pub(super) fn classify_start_failure(error: StartWorkflowError) -> StartApplyFailure {
    match error {
        StartWorkflowError::KeyConflict {
            item_index,
            key_digest,
            existing_workflow_run_id,
            existing_end_kind,
            kept_until,
        } => StartApplyFailure::Refused(CallRefusedAtApply::WorkflowKeyConflict {
            item_index: index(item_index),
            key_digest,
            existing_workflow_run_id,
            existing_end_kind,
            kept_until,
        }),
        StartWorkflowError::RunLimitFull {
            item_index,
            run_limit_id,
            limit_key_digest,
            ..
        } => StartApplyFailure::Refused(CallRefusedAtApply::RunLimitFull {
            item_index: index(item_index),
            run_limit_id,
            limit_key_digest,
        }),
        StartWorkflowError::IdRangeNotOpen {
            item_index,
            retention_class_id,
            range_id,
        } => StartApplyFailure::RangeNotOpen(RangeNotOpen::of(
            item_index,
            retention_class_id,
            range_id,
        )),
        StartWorkflowError::WorkflowRunIdConflict { workflow_run_id } => {
            StartApplyFailure::Refused(CallRefusedAtApply::WorkflowRunIdConflict {
                workflow_run_id,
            })
        }
        StartWorkflowError::Broker(error) => StartApplyFailure::Database(error),
        StartWorkflowError::OutcomeUnknown { statement, source } => panic!(
            "the relay's apply of a held start reported a lost commit reply of `{statement}` \
             although it runs in the relay's uncommitted transaction: {source}"
        ),
        other @ (StartWorkflowError::Validation(_)
        | StartWorkflowError::ClusterSettingsNotRegistered
        | StartWorkflowError::ValueOverRegisteredLimit { .. }
        | StartWorkflowError::BatchTooLarge { .. }
        | StartWorkflowError::ClientClockSkewTooLarge { .. }
        | StartWorkflowError::DeadlineNotAfterDueTime { .. }
        | StartWorkflowError::DueTimeOverMaximum { .. }
        | StartWorkflowError::DeadlineOverMaximum { .. }
        | StartWorkflowError::RetentionClassNotRegistered { .. }
        | StartWorkflowError::WorkflowVersionNotRegistered { .. }
        | StartWorkflowError::WakeUpRouteNotRegistered { .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { .. }
        | StartWorkflowError::OptionsOfDefinitionDiffer { .. }) => refusal_by_code(other),
    }
}

/// A deployment or invalid-call refusal, by its closed code. Pure.
///
/// Panics when the refusal has neither code: each of these variants has one,
/// so a variant without one is a defect of the code tables.
fn refusal_by_code(error: StartWorkflowError) -> StartApplyFailure {
    let item_index = match &error {
        StartWorkflowError::ValueOverRegisteredLimit { item_index, .. }
        | StartWorkflowError::ClientClockSkewTooLarge { item_index, .. }
        | StartWorkflowError::DeadlineNotAfterDueTime { item_index, .. }
        | StartWorkflowError::DueTimeOverMaximum { item_index, .. }
        | StartWorkflowError::DeadlineOverMaximum { item_index, .. }
        | StartWorkflowError::RetentionClassNotRegistered { item_index, .. }
        | StartWorkflowError::WorkflowVersionNotRegistered { item_index, .. }
        | StartWorkflowError::WakeUpRouteNotRegistered { item_index, .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { item_index, .. }
        | StartWorkflowError::IdRangeNotOpen { item_index, .. }
        | StartWorkflowError::KeyConflict { item_index, .. }
        | StartWorkflowError::RunLimitFull { item_index, .. } => index(*item_index),
        StartWorkflowError::Validation(_)
        | StartWorkflowError::ClusterSettingsNotRegistered
        | StartWorkflowError::BatchTooLarge { .. }
        | StartWorkflowError::OptionsOfDefinitionDiffer { .. }
        | StartWorkflowError::WorkflowRunIdConflict { .. }
        | StartWorkflowError::OutcomeUnknown { .. }
        | StartWorkflowError::Broker(_) => 0,
    };
    let text = error.to_string();
    match stored_refusal_code_of(error, CallName::Start) {
        Ok(StoredRefusalCode::Deploy(code)) => {
            StartApplyFailure::Refused(CallRefusedAtApply::DeployRefused { item_index, code })
        }
        Ok(StoredRefusalCode::InvalidCall { code, field: _ }) => {
            StartApplyFailure::Refused(CallRefusedAtApply::InvalidCallRefused { item_index, code })
        }
        Err(failure) => panic!(
            "the workflow start refusal `{text}` has neither a deployment code nor an \
             invalid-call code, so the relay cannot store it: {failure:?}"
        ),
    }
}
