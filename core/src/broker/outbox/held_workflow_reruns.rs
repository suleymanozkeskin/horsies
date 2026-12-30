//! The rerun of a workflow run in a caller's transaction: its held form on
//! the Perennial database and its outbox form on a separate app database
//! (caller command kind 8), and the answer of its inline form.
//!
//! A keyed rerun names a key row that other writers can name, so it never
//! runs in the caller's transaction: the call inserts one held row (state 1,
//! the payload: the source, the rerun chain root and the prepared start of
//! the new run) and a doorbell notice for the relay, after it admits the id
//! range of the new run's id. On a separate app database every rerun is an
//! outbox row with the same payload. The relay applies it after the caller's
//! commit as a root start with the rerun lineage, and stores the answer that
//! `call_answer` reads. The command id is the new run's id.
//!
//! An unkeyed rerun on the Perennial database is written inline (no caller
//! command row); its record is its run row, which `call_answer` probes here.
//! Nothing in this module commits: the caller owns the transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{
    classify_absent_partition_ranges, read_u8_detail, read_uuid_detail, wait_for_replication_on,
    write_opt_i16, write_opt_timestamp, AppOutbox, AppliedCommandOutcome, CallAnswerOutcome,
    CallerCommandAnswerCode, CallerCommandKind, DeferredCallRecord, DeferredCallStorage,
    DeferredRunEntry, HeldCallOrigin, OutboxError, RecordOfCall, ANSWER_DETAIL_VERSION,
    CALLER_COMMAND_PAYLOAD_MAXIMUM, COMMAND_PAYLOAD_VERSION,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::repeat::{read_prepared_workflow_start, write_prepared_workflow_start};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::partitions::range_of_id::range_of_id;
use crate::workflow_engine::start::PreparedWorkflowStart;
use crate::workflow_engine::start_statement::StartWorkflowItemOutcome;
use perennial_core_db::db::{CorePool, ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::{BinaryReader, TextFormKind};

pub(super) const ANSWER_TAG_WORKFLOW_RERUN_STARTED: u8 = 12;
/// The answer of a keyed rerun that replayed its key's run.
pub(super) const ANSWER_TAG_WORKFLOW_RERUN_KEY_REPLAYED: u8 = 13;

/// The inline rerun's record: its workflow run row (with its lineage), and
/// the range state of the new run's id.
static PROBE_INLINE_WORKFLOW_RERUN: TypedStatement = TypedStatement::new(
    "outbox_probe_inline_workflow_rerun",
    concat!(
        "SELECT \
         (w.id IS NOT NULL) AS found, \
         w.rerun_of_workflow_run_id, \
         w.rerun_root_workflow_run_id, \
         w.form, \
         u.item_index, \
         u.retention_class_id, \
         rc.kind AS class_kind, \
         rc.family AS class_family, \
         u.workflow_run_id AS item_run_id, \
         p.range_id, \
         p.lower_id AS range_lower_id, \
         p.state AS range_state, \
         p.purged_at, \
         p.run_rows_lost_at \
     FROM unnest($3::integer[], $4::smallint[], $5::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN perennial.perennial_workflow_runs w \
       ON w.retention_class_id = $1 \
      AND w.id = $2 \
     LEFT JOIN perennial.perennial_retention_classes rc \
       ON rc.retention_class_id = u.retention_class_id \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.workflow_run_id"),
        " \
     ORDER BY u.item_index"
    ),
    &[
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

/// The payload of a workflow rerun of a caller's transaction: the source
/// run, the first run of its rerun chain and the prepared root start of the
/// new run (its input encoded for the new run's tree; its key when keyed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkflowRerunCommand {
    pub source: WorkflowRunLocation,
    pub rerun_root_workflow_run_id: Uuid,
    pub start: PreparedWorkflowStart,
}

impl WorkflowRerunCommand {
    /// The entry of the new run.
    pub(crate) fn run_entries(&self) -> Vec<DeferredRunEntry> {
        vec![DeferredRunEntry::in_class(
            self.start.workflow_run_id,
            self.start.retention_class_id,
        )]
    }
}

fn malformed(reason: &'static str) -> OutboxError {
    OutboxError::MalformedPayload { reason }
}

/// The payload of `command`: the payload version, the kind (8), the source's
/// id and class, the chain root, then the prepared start.
pub(crate) fn encode_workflow_rerun_payload(
    command: &WorkflowRerunCommand,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, OutboxError> {
    let [_, kind_byte] = CallerCommandKind::WorkflowRerun.to_db_code().to_be_bytes();
    let mut buf = vec![COMMAND_PAYLOAD_VERSION, kind_byte];
    origin.write(&mut buf);
    buf.extend_from_slice(command.source.workflow_run_id.as_bytes());
    buf.extend_from_slice(&command.source.retention_class_id.to_be_bytes());
    buf.extend_from_slice(command.rerun_root_workflow_run_id.as_bytes());
    let over = || OutboxError::PayloadOverMaximum {
        actual_bytes: command.start.stored_bytes(),
        limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
    };
    write_prepared_workflow_start(&mut buf, &command.start).map_err(|_| over())?;
    if buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(OutboxError::PayloadOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        });
    }
    Ok(buf)
}

/// Decodes the payload of a kind 8 command. Pure.
pub(crate) fn decode_workflow_rerun_payload(
    bytes: &[u8],
) -> Result<(WorkflowRerunCommand, HeldCallOrigin), OutboxError> {
    let Some(&version) = bytes.first() else {
        return Err(malformed("truncated workflow rerun payload version"));
    };
    if version != COMMAND_PAYLOAD_VERSION {
        return Err(OutboxError::UnsupportedPayloadVersion { found: version });
    }
    let [_, kind_byte] = CallerCommandKind::WorkflowRerun.to_db_code().to_be_bytes();
    let body = bytes
        .strip_prefix([COMMAND_PAYLOAD_VERSION, kind_byte].as_slice())
        .ok_or_else(|| malformed("workflow rerun payload header does not match its kind"))?;
    let mut reader = BinaryReader::new(body, TextFormKind::OutcomeUnknown);
    let origin = HeldCallOrigin::read(&mut reader)?;
    let truncated = |_| malformed("truncated workflow rerun payload");
    let workflow_run_id = reader.read_uuid().map_err(truncated)?;
    let retention_class_id = reader.read_i16().map_err(truncated)?;
    let rerun_root_workflow_run_id = reader.read_uuid().map_err(truncated)?;
    let start = read_prepared_workflow_start(&mut reader)
        .map_err(|_| malformed("invalid workflow start in workflow rerun payload"))?;
    reader
        .finish()
        .map_err(|_| malformed("trailing bytes in workflow rerun payload"))?;
    Ok((
        WorkflowRerunCommand {
            source: WorkflowRunLocation {
                workflow_run_id,
                retention_class_id,
            },
            rerun_root_workflow_run_id,
            start,
        },
        origin,
    ))
}

/// The stored answer of an applied kind 8 command: the new run with its
/// lineage and the located source form, or the run of its key and that form.
/// `source_form` is the form of the located source run. Pure.
pub(crate) fn encode_workflow_rerun_answer(
    command: &WorkflowRerunCommand,
    outcome: &StartWorkflowItemOutcome,
    source_form: WorkflowForm,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = vec![ANSWER_DETAIL_VERSION];
    match *outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => {
            buf.push(ANSWER_TAG_WORKFLOW_RERUN_STARTED);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            buf.extend_from_slice(command.source.workflow_run_id.as_bytes());
            buf.extend_from_slice(command.rerun_root_workflow_run_id.as_bytes());
            write_workflow_form(&mut buf, source_form)?;
            Ok((CallerCommandAnswerCode::Applied, buf))
        }
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id,
            end_kind,
            kept_until,
        } => {
            buf.push(ANSWER_TAG_WORKFLOW_RERUN_KEY_REPLAYED);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            write_opt_i16(&mut buf, end_kind.stored_code());
            write_opt_timestamp(&mut buf, kept_until);
            write_workflow_form(&mut buf, source_form)?;
            Ok((CallerCommandAnswerCode::KeyReplayed, buf))
        }
    }
}

fn write_workflow_form(buf: &mut Vec<u8>, form: WorkflowForm) -> Result<(), OutboxError> {
    let code = u8::try_from(form.as_i16()).map_err(|_| OutboxError::CorruptCommandRecord {
        reason: format!("workflow form {} does not fit one byte", form.as_i16()),
    })?;
    buf.push(code);
    Ok(())
}

fn read_workflow_form(reader: &mut BinaryReader<'_>) -> Result<WorkflowForm, OutboxError> {
    let code = read_u8_detail(reader)?;
    WorkflowForm::from_i16(i16::from(code)).map_err(|_| OutboxError::CorruptCommandRecord {
        reason: format!("unknown workflow form code {code}"),
    })
}

/// Reads the answer of a rerun that started its run
/// (`ANSWER_TAG_WORKFLOW_RERUN_STARTED`).
pub(super) fn read_workflow_rerun_started(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    let workflow_run_id = read_uuid_detail(reader)?;
    let rerun_of_workflow_run_id = read_uuid_detail(reader)?;
    let rerun_root_workflow_run_id = read_uuid_detail(reader)?;
    let form = read_workflow_form(reader)?;
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id,
            rerun_of_workflow_run_id,
            rerun_root_workflow_run_id,
            form,
        },
    ))
}

/// Reads the answer of a keyed rerun that replayed its key's run
/// (`ANSWER_TAG_WORKFLOW_RERUN_KEY_REPLAYED`).
pub(super) fn read_workflow_rerun_key_replayed(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    let workflow_run_id = read_uuid_detail(reader)?;
    let end_kind = super::read_replayed_end_detail(reader)?;
    let kept_until = super::read_opt_timestamp_detail(reader)?;
    let form = read_workflow_form(reader)?;
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowRerunKeyReplayed {
            workflow_run_id,
            end_kind,
            kept_until,
            form,
        },
    ))
}

/// The answer of an inline workflow rerun: its run row, with its lineage;
/// or, with no row, what the range of its id says (not committed yet, not
/// committed, or unknowable).
///
/// Errors: a failed statement; a run row that breaks its contract
/// ([`BrokerError::ReadContract`]).
pub(super) async fn call_answer_inline_workflow_rerun(
    perennial_pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
) -> Result<CallAnswerOutcome, OutboxError> {
    let (run_id, class_id) = call.located_entries()?[0];
    let indexes = vec![0_i32];
    let classes = vec![class_id];
    let runs = vec![run_id];
    let deadline = perennial_pool.caller_work_deadline();
    let probe = &PROBE_INLINE_WORKFLOW_RERUN;
    let mut conn = checkout_batch(perennial_pool, probe, deadline).await?;
    let statement = probe
        .bind()
        .value(&class_id)
        .value(&run_id)
        .value(&indexes)
        .value(&classes)
        .value(&runs)
        .finish();
    let rows = read_on(&mut conn, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = rows.first() else {
        let probe = format!("the probe of the inline workflow rerun {run_id}");
        let breach = ContractBreach::impossible(probe, "it answered no row for its one entry");
        return Err(BrokerError::from(breach).into());
    };
    let found: bool = column(row, probe, "found").map_err(BrokerError::from)?;
    if !found {
        return classify_absent_partition_ranges(
            &mut conn,
            log,
            &rows,
            probe,
            RecordOfCall::RunRow,
            None,
            deadline,
        )
        .await;
    }
    let source: Option<Uuid> =
        column(row, probe, "rerun_of_workflow_run_id").map_err(BrokerError::from)?;
    let root: Option<Uuid> =
        column(row, probe, "rerun_root_workflow_run_id").map_err(BrokerError::from)?;
    let (Some(rerun_of_workflow_run_id), Some(rerun_root_workflow_run_id)) = (source, root) else {
        let run = format!("the run of the inline workflow rerun {run_id}");
        return Err(BrokerError::from(ContractBreach::fact_missing(run, "rerun lineage")).into());
    };
    let form_code: i16 = column(row, probe, "form").map_err(BrokerError::from)?;
    let form =
        WorkflowForm::from_i16(form_code).map_err(|_| OutboxError::CorruptCommandRecord {
            reason: format!("the inline workflow rerun {run_id} has unknown form code {form_code}"),
        })?;
    wait_for_replication_on(&mut conn, log, deadline).await?;
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: run_id,
            rerun_of_workflow_run_id,
            rerun_root_workflow_run_id,
            form,
        },
    ))
}

#[cfg(test)]
mod pure_tests {
    use chrono::{DateTime, Utc};

    use super::*;
    use crate::broker::enqueue_task::ReplayedRunEnd;
    use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};
    use perennial_core_model::catalog::RunEndKind;

    fn command() -> WorkflowRerunCommand {
        WorkflowRerunCommand {
            source: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(3),
                retention_class_id: 2,
            },
            rerun_root_workflow_run_id: Uuid::from_u128(4),
            start: PreparedWorkflowStart {
                workflow_run_id: Uuid::from_u128(5),
                workflow_name: "wf.rerun".to_owned(),
                version: Some(2),
                priority_override: None,
                retention_class_id: 2,
                request_digest: Uuid::from_u128(6),
                encoded_input: b"\x00{}".to_vec(),
                started_at: DateTime::<Utc>::UNIX_EPOCH,
                due: WorkflowStartDue::Immediate,
                deadline: WorkflowStartDeadline::OfVersion,
                once: None,
                declared_run_limit: None,
                trace: None,
            },
        }
    }

    #[test]
    fn a_workflow_rerun_payload_round_trips_and_another_kinds_header_is_malformed() {
        let original = command();
        let bytes =
            encode_workflow_rerun_payload(&original, HeldCallOrigin::Caller).expect("encode");
        assert_eq!(
            decode_workflow_rerun_payload(&bytes).expect("decode").0,
            original
        );
        let mut start_kind = bytes.clone();
        start_kind[1] = 1;
        assert!(decode_workflow_rerun_payload(&start_kind).is_err());
        let mut trailing = bytes;
        trailing.push(0);
        assert!(decode_workflow_rerun_payload(&trailing).is_err());
    }

    #[test]
    fn a_started_rerun_answers_its_run_and_lineage_and_a_replayed_key_answers_its_run() {
        let original = command();
        let read_back = |outcome: &StartWorkflowItemOutcome| {
            let (code, detail) = encode_workflow_rerun_answer(
                &original,
                outcome,
                perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
            )
            .expect("encode answer");
            super::super::decode_command_answer(
                CallerCommandKind::WorkflowRerun,
                code.to_db_code(),
                Some(&detail),
            )
            .expect("a readable answer")
        };
        let started = StartWorkflowItemOutcome::Started {
            workflow_run_id: Uuid::from_u128(5),
            workflow_version_id: 1,
            version: 2,
            form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
            due_at: DateTime::<Utc>::UNIX_EPOCH,
            deadline: None,
            route_id: 1,
            limit: crate::workflow_engine::start_statement::StartLimitDisposition::Unlimited,
        };
        assert_eq!(
            read_back(&started),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunApplied {
                workflow_run_id: Uuid::from_u128(5),
                rerun_of_workflow_run_id: Uuid::from_u128(3),
                rerun_root_workflow_run_id: Uuid::from_u128(4),
                form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
            })
        );
        for end_kind in [
            ReplayedRunEnd::NotEnded,
            ReplayedRunEnd::Ended(RunEndKind::Completed),
            ReplayedRunEnd::Ended(RunEndKind::DeadlinePassed),
        ] {
            let replayed = StartWorkflowItemOutcome::Replayed {
                workflow_run_id: Uuid::from_u128(9),
                end_kind,
                kept_until: None,
            };
            assert_eq!(
                read_back(&replayed),
                CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunKeyReplayed {
                    workflow_run_id: Uuid::from_u128(9),
                    end_kind,
                    kept_until: None,
                    form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
                })
            );
        }
    }

    #[test]
    fn a_payload_of_an_unknown_version_is_refused_with_its_found_version() {
        let mut prepared = encode_workflow_rerun_payload(&command(), HeldCallOrigin::Caller)
            .expect("encode prepared payload");
        prepared[0] = 3;
        let error = decode_workflow_rerun_payload(&prepared).expect_err("an old prepared version");
        assert!(
            matches!(error, OutboxError::UnsupportedPayloadVersion { found: 3 }),
            "{error}"
        );

        let mut names = vec![super::super::call_names::OUTBOX_PAYLOAD_VERSION, 4];
        names[0] = 3;
        let error = super::super::call_names::decode_outbox_task_rerun(&names)
            .expect_err("an old names version");
        assert!(
            matches!(error, OutboxError::UnsupportedPayloadVersion { found: 3 }),
            "{error}"
        );
    }

    #[test]
    fn a_held_workflow_answer_with_an_end_code_outside_the_closed_set_is_a_corrupt_record() {
        let original = command();
        let replayed = StartWorkflowItemOutcome::Replayed {
            workflow_run_id: Uuid::from_u128(9),
            end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
            kept_until: None,
        };
        let (code, mut detail) = encode_workflow_rerun_answer(
            &original,
            &replayed,
            perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
        )
        .expect("encode answer");
        // version, tag, 16 bytes of run id, presence byte, then the i16 code.
        assert_eq!(detail[18], 1);
        detail[19..21].copy_from_slice(&9_i16.to_be_bytes());
        let read = super::super::decode_command_answer(
            CallerCommandKind::WorkflowRerun,
            code.to_db_code(),
            Some(&detail),
        );
        match read {
            Err(OutboxError::CorruptCommandRecord { reason }) => {
                assert!(reason.contains("end_kind 9"), "{reason}");
            }
            other => panic!("expected a corrupt record, got {other:?}"),
        }
    }
}
