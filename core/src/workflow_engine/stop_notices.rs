//! The stop notices of the step attempts that the workflow engine stops.
//!
//! The ending of a run and a `stop_steps` call request the stop of begun step
//! attempts in the transaction of a wake-up. The worker that runs an attempt
//! learns of the request by a notice on [`CANCEL_CHANNEL`], as for the cancel
//! of one task run. Without a notice, it learns of it only by the stop poll
//! after its next beat.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::core_rows::{query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::worker::cancel_router::CANCEL_CHANNEL;

/// The payload is `<task_run_id> <claim_generation> <stop_cause>`: the cancel
/// router of the worker reads it.
static OWE_STOP_NOTICES: TypedStatement = TypedStatement::new(
    "stop_notices_owe",
    "SELECT horsies.horsies_owe_notice( \
                $2, \
                q.task_run_id::text || ' ' || q.claim_generation::text || ' ' || q.stop_cause::text) \
     FROM horsies.horsies_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) \
       AND q.state = 5",
    &[ParameterType::UuidArray, ParameterType::Text],
);

/// Owes one stop notice for each task run of `stopped` whose entry is stop
/// requested (state 5). The caller requested the stops in `tx`, and pokes the
/// notice pump after its commit. An attempt that ended before the request has
/// no such entry and gets no notice.
pub(crate) async fn owe_stop_notices_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stopped: &[Uuid],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if stopped.is_empty() {
        return Ok(());
    }
    let task_run_ids = stopped.to_vec();
    let owe = OWE_STOP_NOTICES
        .bind()
        .value(&task_run_ids)
        .value(&CANCEL_CHANNEL)
        .finish();
    let _owed_rows = query_in(tx, log, &owe, deadline).await?;
    Ok(())
}
