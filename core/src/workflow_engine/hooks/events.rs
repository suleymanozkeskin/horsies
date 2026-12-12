//! The event 'end hook not started' of the owner run.
//!
//! Kind 10 of the workflow run events: `code` is the cause (1 the depth limit,
//! 2 a full `REFUSE` run limit, 3 a task target that is no longer a queued
//! task), `step_seq` the subject step (NULL for a run end), `data` the 1-based
//! hook index as a big-endian `i16`: the `hook` of the API's event, 1-based
//! like its `step`. The insert writes its feed event in the same statement.

use crate::broker::core_rows::{query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::catalog::WorkflowEventKind;
use crate::db::{ParameterType, Transaction, WorkDeadline};
use crate::workflow_engine::hooks::model::{HookIndex, HookNotStartedCause};
use crate::workflow_engine::hooks::start::HookStartInput;
use crate::workflow_engine::signals::workflow_run_leaves_in;

/// Writes the event for hook `index` of `input`'s end, in the owner's leaf.
pub(crate) async fn write_hook_not_started_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    input: &HookStartInput<'_>,
    index: HookIndex,
    cause: HookNotStartedCause,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let owner = input.owner.run;
    let Some(leaves) = workflow_run_leaves_in(tx, log, owner, deadline).await? else {
        panic!(
            "end hook not started: workflow run {} has no leaf while this transaction writes its \
             end",
            owner.workflow_run_id
        );
    };
    let sql = format!(
        "WITH ev AS ( \
             INSERT INTO horsies.{leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, \
                 operator_reason \
             ) VALUES ( \
                 $1, nextval('horsies.horsies_workflow_run_event_seq'), $2, $3, $4, $5, $6, \
                 int2send($7), NULL \
             ) \
             RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason \
         ), feed AS ( \
             INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
             SELECT pg_current_xact_id()::text::bigint, nextval('horsies.horsies_feed_pending_seq'), \
                    1::smallint, \
                    horsies.horsies_feed_event(8::smallint, ev.workflow_run_id, NULL::uuid, ev.kind, \
                                       ev.code, ev.seq, ev.at, \
                                       horsies.horsies_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint), \
                                       ev.operator_reason) \
             FROM ev \
         ) \
         SELECT seq FROM ev",
        leaf = leaves.events
    );
    let kind = WorkflowEventKind::EndHookNotStarted.to_db_code();
    let code = cause.to_db_code();
    let step_seq = input.subject.stored_step_seq();
    let hook_index = index.get();
    let rows = query_unnamed_in(
        tx,
        log,
        "end_hooks_insert_not_started_event",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[
            &owner.workflow_run_id,
            &input.now,
            &step_seq,
            &kind,
            &code,
            &owner.retention_class_id,
            &hook_index,
        ],
        deadline,
    )
    .await?;
    assert!(
        !rows.is_empty(),
        "end hook not started: the event insert of run {} returned no row",
        owner.workflow_run_id
    );
    Ok(())
}
