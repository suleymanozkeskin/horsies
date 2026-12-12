//! The suspect lists of child process incidents, read for a window of the
//! feed. The read gives the stored payloads; the decoder names their workflow
//! versions from the registry and builds the groups ([`suspect_groups_of`]).
//!
//! The suspect list is the one fact of an incident that its packed event does
//! not hold: it is up to 64 KiB, and the incident row that holds it is swept
//! after the declared record window. A window read asks for the rows of its
//! incidents; an incident whose row is gone is not in the answer, and its
//! decoded event says `DroppedByRetention`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};

use crate::broker::core_rows::{column, query_on, StatementLog};
use crate::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use crate::feed::decode::FactsReadError;
use crate::feed::event::{SuspectGroup, SuspectRun};
use crate::worker::probation::IncidentSuspectsPayload;

/// Why the suspect list of an incident cannot be read. Nothing changed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum IncidentSuspectsError {
    /// The stored list is not the payload that the worker encodes.
    #[error("the suspect list of incident {incident_id} does not decode: {cause}")]
    Undecodable { incident_id: i64, cause: String },
    /// A group names a workflow version id that has no registry row.
    #[error("incident {incident_id} names the workflow version id {workflow_version_id}, which has no registry row")]
    VersionNotRegistered {
        incident_id: i64,
        workflow_version_id: i32,
    },
}

static READ_INCIDENT_SUSPECTS: TypedStatement = TypedStatement::new(
    "feed_decode_read_incident_suspects",
    "SELECT incident_id AS id, suspects \
     FROM horsies.horsies_child_process_incidents WHERE incident_id = ANY($1)",
    &[ParameterType::Int8Array],
);

/// The suspect payloads of the incidents in `wanted` whose rows still exist.
///
/// Effects: reads only.
///
/// Errors: [`FactsReadError`].
pub(crate) async fn read_payloads(
    pool: &CorePool,
    log: StatementLog,
    wanted: &BTreeSet<i64>,
) -> Result<HashMap<i64, IncidentSuspectsPayload>, FactsReadError> {
    if wanted.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<i64> = wanted.iter().copied().collect();
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FactsReadError::Statement(StatementFailure::NotSent {
                statement: READ_INCIDENT_SUSPECTS.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let rows = query_on(
        &mut connection,
        log,
        &READ_INCIDENT_SUSPECTS.bind().value(&ids).finish(),
        deadline,
    )
    .await
    .map_err(FactsReadError::Statement)?;
    let mut payloads = HashMap::with_capacity(rows.len());
    for row in rows {
        let incident_id: i64 = column(&row, &READ_INCIDENT_SUSPECTS, "id")?;
        let bytes: Vec<u8> = column(&row, &READ_INCIDENT_SUSPECTS, "suspects")?;
        let payload =
            serde_json::from_slice(&bytes).map_err(|error| IncidentSuspectsError::Undecodable {
                incident_id,
                cause: error.to_string(),
            })?;
        payloads.insert(incident_id, payload);
    }
    Ok(payloads)
}

/// The groups of one payload: the task groups, then the workflow groups with
/// their version numbers from `versions`. Pure.
///
/// Errors: [`IncidentSuspectsError::VersionNotRegistered`].
pub(crate) fn suspect_groups_of(
    incident_id: i64,
    payload: &IncidentSuspectsPayload,
    versions: &HashMap<i32, (String, u16)>,
) -> Result<Vec<SuspectGroup>, IncidentSuspectsError> {
    let mut groups = Vec::with_capacity(payload.groups.len() + payload.workflow_groups.len());
    for group in &payload.groups {
        groups.push(SuspectGroup {
            name: group.task_name.clone(),
            workflow_version: None,
            count: group.count,
            already_suspects: group.already_suspects,
            runs: group
                .task_run_ids
                .iter()
                .copied()
                .map(SuspectRun::Task)
                .collect(),
        });
    }
    for group in &payload.workflow_groups {
        let (_, version) = versions.get(&group.workflow_version_id).ok_or(
            IncidentSuspectsError::VersionNotRegistered {
                incident_id,
                workflow_version_id: group.workflow_version_id,
            },
        )?;
        groups.push(SuspectGroup {
            name: group.workflow_name.clone(),
            workflow_version: Some(*version),
            count: group.count,
            already_suspects: group.already_suspects,
            runs: group
                .workflow_run_ids
                .iter()
                .copied()
                .map(SuspectRun::Workflow)
                .collect(),
        });
    }
    Ok(groups)
}
