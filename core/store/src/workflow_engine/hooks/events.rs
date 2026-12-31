//! The event 'end hook not started' of the owner run.
//!
//! Kind 10 of the workflow run events: `code` is the cause (1 the depth limit,
//! 2 a full `REFUSE` run limit, 3 a task target that is no longer a queued
//! task), `step_seq` the subject step (NULL for a run end), `data` the 1-based
//! hook index as a big-endian `i16`: the `hook` of the API's event, 1-based
//! like its `step`. The insert writes its feed event in the same statement.

use chrono::{DateTime, Utc};

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::hooks::model::{HookIndex, HookSubject};
use crate::workflow_engine::signals::workflow_run_leaves_in;
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};
use perennial_core_model::catalog::WorkflowEventKind;
use perennial_core_model::core::defaults::FEED_GROUP_EVENTS_MAXIMUM;
use perennial_core_model::events::feed_codes::HookNotStartedCause;

/// One hook that started no run, with its cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HookNotStarted {
    pub subject: HookSubject,
    pub index: HookIndex,
    pub cause: HookNotStartedCause,
}

/// The insert of one event for each element of the arrays, in their order, into
/// `events_leaf`, with one feed group. It answers the seq of each event.
fn not_started_events_sql(events_leaf: &str) -> String {
    format!(
        "WITH ev AS ( \
             INSERT INTO perennial.{events_leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, \
                 operator_reason \
             ) \
             SELECT $1, pg_catalog.nextval('perennial.perennial_workflow_run_event_seq'::regclass), $2, u.step_seq, $3, \
                    u.code, $4, int2send(u.hook_index), NULL \
             FROM unnest($5::int4[], $6::int2[], $7::int2[]) \
                  WITH ORDINALITY AS u(step_seq, code, hook_index, ord) \
             ORDER BY u.ord \
             RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason \
         ), feed AS ( \
             INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                    count(*)::smallint, \
                    string_agg( \
                        perennial.perennial_feed_event(8::smallint, ev.workflow_run_id, NULL::uuid, ev.kind, \
                                           ev.code, ev.seq, ev.at, \
                                           perennial.perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint), \
                                           ev.operator_reason), \
                        ''::bytea ORDER BY ev.seq) \
             FROM ev \
             HAVING count(*) > 0 \
         ) \
         SELECT seq FROM ev"
    )
}

/// Writes one event for each hook of `hooks`, in their order, in the leaf of
/// the owner run `owner`, at the time `at`. A statement writes at most
/// [`FEED_GROUP_EVENTS_MAXIMUM`] events with one feed group. Writes nothing for
/// no hook.
///
/// Errors: a statement failed; the transaction is aborted then. The owner run
/// has no leaf while the transaction writes one of its ends, or the insert
/// answers another count of events ([`BrokerError::ReadContract`]): the caller
/// rolls back.
pub(crate) async fn write_hooks_not_started_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (owner, at): (WorkflowRunLocation, DateTime<Utc>),
    hooks: &[HookNotStarted],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if hooks.is_empty() {
        return Ok(());
    }
    let Some(leaves) = workflow_run_leaves_in(tx, log, owner, deadline).await? else {
        return Err(ContractBreach::fact_missing(
            format!("workflow run {}", owner.workflow_run_id),
            "partition while this transaction writes its end",
        )
        .into());
    };
    let sql = not_started_events_sql(&leaves.events);
    let kind = WorkflowEventKind::EndHookNotStarted.to_db_code();
    for chunk in hooks.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        let steps: Vec<Option<i32>> = chunk
            .iter()
            .map(|hook| hook.subject.stored_step_seq())
            .collect();
        let codes: Vec<i16> = chunk.iter().map(|hook| hook.cause.to_db_code()).collect();
        let indexes: Vec<i16> = chunk.iter().map(|hook| hook.index.get()).collect();
        let rows = query_unnamed_in(
            tx,
            log,
            "end_hooks_insert_not_started_events",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Timestamptz,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Int4Array,
                ParameterType::Int2Array,
                ParameterType::Int2Array,
            ],
            &[
                &owner.workflow_run_id,
                &at,
                &kind,
                &owner.retention_class_id,
                &steps,
                &codes,
                &indexes,
            ],
            deadline,
        )
        .await?;
        if rows.len() != chunk.len() {
            return Err(ContractBreach::impossible(
                format!(
                    "the insert of the events 'end hook not started' of workflow run {}",
                    owner.workflow_run_id
                ),
                format!("it answered {} of {} events", rows.len(), chunk.len()),
            )
            .into());
        }
    }
    Ok(())
}
