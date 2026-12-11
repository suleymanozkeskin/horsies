//! The rerun of a workflow run in a caller's transaction: its held form on
//! the horsies database and its outbox form on a separate app database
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
//! An unkeyed rerun on the horsies database is written inline (no caller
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

use super::held_workflow_calls::{
    admit_and_hold_starts, check_items_at_clock, write_outbox_row, HeldWorkflowCall, HeldWrite,
};
use super::{
    classify_absent_partition_ranges, read_uuid_detail, wait_for_replication_on, write_opt_i16,
    write_opt_timestamp, AppOutbox, AppliedCommandOutcome, CallAnswerOutcome,
    CallerCommandAnswerCode, CallerCommandKind, DeferredCallRecord, DeferredCallStorage,
    OutboxError, ANSWER_DETAIL_VERSION, CALLER_COMMAND_PAYLOAD_MAXIMUM, COMMAND_PAYLOAD_VERSION,
};
use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::repeat::{
    read_prepared_workflow_start, write_prepared_workflow_start, BinaryReader, TextFormKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::config::app_databases::AppDatabaseName;
use crate::db::{CorePool, ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::start::PreparedWorkflowStart;
use crate::workflow_engine::start_statement::StartWorkflowItemOutcome;

pub(super) const ANSWER_TAG_WORKFLOW_RERUN_STARTED: u8 = 12;
/// The answer of a keyed rerun that replayed its key's run has the tag of a
/// held start's replay (`held_workflow_calls`).
const ANSWER_TAG_WORKFLOW_KEY_REPLAYED: u8 = 7;

/// The inline rerun's record: its workflow run row (with its lineage), and
/// the range state of the new run's id.
static PROBE_INLINE_WORKFLOW_RERUN: TypedStatement = TypedStatement::new(
    "outbox_probe_inline_workflow_rerun",
    "SELECT \
         (w.id IS NOT NULL) AS found, \
         w.rerun_of_workflow_run_id, \
         w.rerun_root_workflow_run_id, \
         u.item_index, \
         u.retention_class_id, \
         rc.kind AS class_kind, \
         p.range_id, \
         p.state AS range_state, \
         p.purged_at \
     FROM unnest($3::integer[], $4::smallint[], $5::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN horsies.horsies_workflow_runs w \
       ON w.retention_class_id = $1 \
      AND w.id = $2 \
     LEFT JOIN horsies.horsies_retention_classes rc \
       ON rc.retention_class_id = u.retention_class_id \
     LEFT JOIN horsies.horsies_partition_ranges p \
       ON p.retention_class_id = u.retention_class_id \
      AND p.lower_id <= u.workflow_run_id \
      AND p.upper_id > u.workflow_run_id \
     ORDER BY u.item_index",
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
    /// The `(run id, retention class)` entry of the new run.
    fn run_entries(&self) -> Vec<(Uuid, i16)> {
        vec![(self.start.workflow_run_id, self.start.retention_class_id)]
    }
}

fn malformed(reason: &'static str) -> OutboxError {
    OutboxError::MalformedPayload { reason }
}

/// The payload of `command`: the payload version, the kind (8), the source's
/// id and class, the chain root, then the prepared start.
pub(crate) fn encode_workflow_rerun_payload(
    command: &WorkflowRerunCommand,
) -> Result<Vec<u8>, OutboxError> {
    let [_, kind_byte] = CallerCommandKind::WorkflowRerun.to_db_code().to_be_bytes();
    let mut buf = vec![COMMAND_PAYLOAD_VERSION, kind_byte];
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
) -> Result<WorkflowRerunCommand, OutboxError> {
    let [_, kind_byte] = CallerCommandKind::WorkflowRerun.to_db_code().to_be_bytes();
    let body = bytes
        .strip_prefix([COMMAND_PAYLOAD_VERSION, kind_byte].as_slice())
        .ok_or_else(|| malformed("workflow rerun payload header does not match its kind"))?;
    let mut reader = BinaryReader::new(body, TextFormKind::OutcomeUnknown);
    let truncated = |_| malformed("truncated workflow rerun payload");
    let workflow_run_id = reader.read_uuid().map_err(truncated)?;
    let retention_class_id = reader.read_i16().map_err(truncated)?;
    let rerun_root_workflow_run_id = reader.read_uuid().map_err(truncated)?;
    let start = read_prepared_workflow_start(&mut reader)
        .map_err(|_| malformed("invalid workflow start in workflow rerun payload"))?;
    reader
        .finish()
        .map_err(|_| malformed("trailing bytes in workflow rerun payload"))?;
    Ok(WorkflowRerunCommand {
        source: WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        },
        rerun_root_workflow_run_id,
        start,
    })
}

/// The stored answer of an applied kind 8 command: the new run with its
/// lineage, or the run of its key. Pure.
pub(crate) fn encode_workflow_rerun_answer(
    command: &WorkflowRerunCommand,
    outcome: &StartWorkflowItemOutcome,
) -> (CallerCommandAnswerCode, Vec<u8>) {
    let mut buf = vec![ANSWER_DETAIL_VERSION];
    match *outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => {
            buf.push(ANSWER_TAG_WORKFLOW_RERUN_STARTED);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            buf.extend_from_slice(command.source.workflow_run_id.as_bytes());
            buf.extend_from_slice(command.rerun_root_workflow_run_id.as_bytes());
            (CallerCommandAnswerCode::Applied, buf)
        }
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id,
            end_kind,
            kept_until,
        } => {
            buf.push(ANSWER_TAG_WORKFLOW_KEY_REPLAYED);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            write_opt_i16(&mut buf, end_kind);
            write_opt_timestamp(&mut buf, kept_until);
            (CallerCommandAnswerCode::KeyReplayed, buf)
        }
    }
}

/// Reads the answer of a rerun that started its run
/// (`ANSWER_TAG_WORKFLOW_RERUN_STARTED`).
pub(super) fn read_workflow_rerun_started(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: read_uuid_detail(reader)?,
            rerun_of_workflow_run_id: read_uuid_detail(reader)?,
            rerun_root_workflow_run_id: read_uuid_detail(reader)?,
        },
    ))
}

/// Holds a keyed workflow rerun in the caller's open transaction on the
/// horsies database: one caller command row of kind 8 and its relay notice,
/// after the admission of the new run's id range. Its command id is the new
/// run's id.
pub(crate) async fn workflow_rerun_in_caller_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    command: &WorkflowRerunCommand,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let payload = encode_workflow_rerun_payload(command)?;
    let held = HeldWrite {
        command_id: command.start.workflow_run_id,
        kind: CallerCommandKind::WorkflowRerun,
        payload: &payload,
    };
    let items = std::slice::from_ref(&command.start);
    let _limit_bytes = check_items_at_clock(tx, log, items, deadline).await?;
    let caller_transaction = admit_and_hold_starts(tx, log, &held, items, deadline).await?;
    Ok(HeldWorkflowCall {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            kind: CallerCommandKind::WorkflowRerun,
            command_id: held.command_id,
            run_entries: command.run_entries(),
        },
        caller_transaction,
    })
}

/// Writes a workflow rerun, keyed or not, as an outbox row of kind 8 in the
/// caller's open transaction on a separate app database, under the shared
/// call lock. The relay applies it on the horsies database after the commit.
pub(crate) async fn outbox_workflow_rerun_in_tx(
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    outbox: &AppOutbox,
    command: &WorkflowRerunCommand,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let payload = encode_workflow_rerun_payload(command)?;
    let held = HeldWrite {
        command_id: command.start.workflow_run_id,
        kind: CallerCommandKind::WorkflowRerun,
        payload: &payload,
    };
    write_outbox_row(app_tx, log, outbox, &held, command.run_entries(), deadline).await
}

/// The answer of an inline workflow rerun: its run row, with its lineage;
/// or, with no row, what the range of its id says (not committed yet, not
/// committed, or unknowable).
pub(super) async fn call_answer_inline_workflow_rerun(
    horsies_pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
) -> Result<CallAnswerOutcome, OutboxError> {
    let (run_id, class_id) = call.run_entries[0];
    let indexes = vec![0_i32];
    let classes = vec![class_id];
    let runs = vec![run_id];
    let deadline = horsies_pool.caller_work_deadline();
    let probe = &PROBE_INLINE_WORKFLOW_RERUN;
    let mut conn = checkout_batch(horsies_pool, probe, deadline).await?;
    let statement = probe
        .bind()
        .value(&class_id)
        .value(&run_id)
        .value(&indexes)
        .value(&classes)
        .value(&runs)
        .finish();
    let rows = query_on(&mut conn, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = rows.first() else {
        panic!("the inline workflow rerun probe of {run_id} returned no row for its one entry");
    };
    let found: bool = column(row, probe, "found").map_err(BrokerError::from)?;
    if !found {
        return classify_absent_partition_ranges(&rows, probe, None);
    }
    let source: Option<Uuid> =
        column(row, probe, "rerun_of_workflow_run_id").map_err(BrokerError::from)?;
    let root: Option<Uuid> =
        column(row, probe, "rerun_root_workflow_run_id").map_err(BrokerError::from)?;
    let (Some(rerun_of_workflow_run_id), Some(rerun_root_workflow_run_id)) = (source, root) else {
        panic!(
            "the inline workflow rerun {run_id} has a run row with no rerun lineage, outside its \
             origin CHECK"
        );
    };
    wait_for_replication_on(&mut conn, log, deadline).await?;
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: run_id,
            rerun_of_workflow_run_id,
            rerun_root_workflow_run_id,
        },
    ))
}

#[cfg(test)]
mod pure_tests {
    use chrono::{DateTime, Utc};

    use super::*;
    use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue};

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
        let bytes = encode_workflow_rerun_payload(&original).expect("encode");
        assert_eq!(
            decode_workflow_rerun_payload(&bytes).expect("decode"),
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
            let (code, detail) = encode_workflow_rerun_answer(&original, outcome);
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
            form: crate::broker::registries::WorkflowForm::DurableFunction,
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
            })
        );
        let replayed = StartWorkflowItemOutcome::Replayed {
            workflow_run_id: Uuid::from_u128(9),
            end_kind: Some(1),
            kept_until: None,
        };
        assert_eq!(
            read_back(&replayed),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowKeyReplayed {
                workflow_run_id: Uuid::from_u128(9),
                end_kind: Some(1),
                kept_until: None,
            })
        );
    }
}
