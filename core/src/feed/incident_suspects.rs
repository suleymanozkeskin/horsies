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

use crate::broker::core_rows::{column, read_on, StatementLog};
use crate::broker::incident_suspects::IncidentSuspectsPayload;
use crate::feed::decode::FactsReadError;
use crate::feed::event::SuspectGroup;
use perennial_core_db::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};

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
     FROM perennial.perennial_child_process_incidents WHERE incident_id = ANY($1)",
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
    let rows = read_on(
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
        let bytes: &[u8] = column(&row, &READ_INCIDENT_SUSPECTS, "suspects")?;
        let payload =
            serde_json::from_slice(bytes).map_err(|error| IncidentSuspectsError::Undecodable {
                incident_id,
                cause: error.to_string(),
            })?;
        payloads.insert(incident_id, payload);
    }
    Ok(payloads)
}

/// The groups of one owned payload, moving group names and run id lists
/// without cloning. Pure.
///
/// Errors: [`IncidentSuspectsError::VersionNotRegistered`].
pub(crate) fn suspect_groups_from_owned(
    incident_id: i64,
    payload: IncidentSuspectsPayload,
    versions: &HashMap<i32, (String, u16)>,
) -> Result<Vec<SuspectGroup>, IncidentSuspectsError> {
    let mut groups = Vec::with_capacity(payload.groups.len() + payload.workflow_groups.len());
    for group in payload.groups {
        groups.push(SuspectGroup::TaskRuns {
            name: group.task_name,
            count: group.count,
            already_suspects: group.already_suspects,
            runs: group.task_run_ids,
        });
    }
    for group in payload.workflow_groups {
        let (_, version) = versions.get(&group.workflow_version_id).ok_or(
            IncidentSuspectsError::VersionNotRegistered {
                incident_id,
                workflow_version_id: group.workflow_version_id,
            },
        )?;
        groups.push(SuspectGroup::WorkflowRuns {
            name: group.workflow_name,
            version: *version,
            count: group.count,
            already_suspects: group.already_suspects,
            runs: group.workflow_run_ids,
        });
    }
    Ok(groups)
}

/// The groups of one payload: the task groups, then the workflow groups with
/// their version numbers from `versions`. Pure.
///
/// Errors: [`IncidentSuspectsError::VersionNotRegistered`].
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn suspect_groups_of(
    incident_id: i64,
    payload: &IncidentSuspectsPayload,
    versions: &HashMap<i32, (String, u16)>,
) -> Result<Vec<SuspectGroup>, IncidentSuspectsError> {
    suspect_groups_from_owned(incident_id, payload.clone(), versions)
}

#[cfg(test)]
mod incident_suspects_perf_tests {
    use uuid::Uuid;

    use super::*;
    use crate::broker::incident_suspects::{IncidentSuspectGroup, WakeUpIncidentSuspectGroup};

    #[test]
    fn suspect_groups_from_owned_moves_names_and_run_vecs_without_cloning() {
        let task_name = "demo.task".to_owned();
        let task_runs = vec![Uuid::from_u128(1), Uuid::from_u128(2)];
        let wf_name = "demo.wf".to_owned();
        let wf_runs = vec![Uuid::from_u128(3), Uuid::from_u128(4)];
        let task_name_ptr = task_name.as_ptr();
        let task_runs_ptr = task_runs.as_ptr();
        let wf_name_ptr = wf_name.as_ptr();
        let wf_runs_ptr = wf_runs.as_ptr();

        let payload = IncidentSuspectsPayload {
            groups: vec![IncidentSuspectGroup {
                task_name_id: 1,
                task_name,
                count: 2,
                already_suspects: 0,
                task_run_ids: task_runs,
                omitted_ids: 0,
            }],
            workflow_groups: vec![WakeUpIncidentSuspectGroup {
                workflow_version_id: 7,
                workflow_name: wf_name,
                count: 2,
                already_suspects: 0,
                workflow_run_ids: wf_runs,
                omitted_ids: 0,
            }],
        };
        let mut versions = HashMap::new();
        versions.insert(7, ("demo.wf".to_owned(), 1_u16));

        let groups = suspect_groups_from_owned(99, payload, &versions).expect("groups");
        assert_eq!(groups.len(), 2);
        match &groups[0] {
            SuspectGroup::TaskRuns { name, runs, .. } => {
                assert_eq!(name.as_ptr(), task_name_ptr);
                assert_eq!(runs.as_ptr(), task_runs_ptr);
            }
            SuspectGroup::WorkflowRuns { .. } => panic!("expected task group"),
        }
        match &groups[1] {
            SuspectGroup::WorkflowRuns { name, runs, .. } => {
                assert_eq!(name.as_ptr(), wf_name_ptr);
                assert_eq!(runs.as_ptr(), wf_runs_ptr);
            }
            SuspectGroup::TaskRuns { .. } => panic!("expected workflow group"),
        }
    }
}
