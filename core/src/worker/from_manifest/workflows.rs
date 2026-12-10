//! The workflow parts of a worker's plan and claim setup: the wake-up policy
//! of the recovery settings, the wake-up claim routes of the registration,
//! and the workflow versions that the worker serves. Pure.
//!
//! The worker serves the versions of its durable functions: its children
//! run the durable engine. It claims no wake-up of a graph version; the
//! graph engine runs in the child host of a later build.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::time::Duration;

use super::claimed::{execution_of, QueueNames};
use super::{AppDefinitions, WakeUpPolicyRefused};
use crate::broker::claims::WakeUpClaimRouteInput;
use crate::broker::registries::{ExecutionMode, RegisteredIds, WorkflowForm};
use crate::core::config::recovery::RecoveryConfig;
use crate::worker::claim_pass::RegisteredWorkflowVersions;
use crate::worker::executor::slots::route::ClaimPlan;
use crate::worker::executor::slots::ExecutionClass;
use crate::workflow_engine::wake_up::{WakeUpPolicy, DEFAULT_WAKE_UP_CANCEL_GRACE_MS};

/// The wake-up policy of a worker of `definitions` with the recovery
/// settings `recovery`: none when the definitions hold no workflow version.
/// Pure.
///
/// Errors: [`WakeUpPolicyRefused::CrashLimitNotSet`] when workflow versions
/// are declared and the settings set no crash limit;
/// [`WakeUpPolicyRefused::Policy`] when the timing is refused.
pub(super) fn wake_up_policy_of(
    recovery: &RecoveryConfig,
    definitions: &AppDefinitions,
) -> Result<Option<WakeUpPolicy>, WakeUpPolicyRefused> {
    let versions = definitions.workflow_versions.len();
    match (versions, recovery.wake_up_crash_limit) {
        (0, _) => Ok(None),
        (_, None) => Err(WakeUpPolicyRefused::CrashLimitNotSet { versions }),
        (_, Some(limit)) => WakeUpPolicy::new(
            Duration::from_millis(recovery.wake_up_time_limit_ms),
            Duration::from_millis(recovery.wake_up_time_slice_ms),
            Duration::from_millis(recovery.wake_up_linger_ms),
            Duration::from_millis(DEFAULT_WAKE_UP_CANCEL_GRACE_MS),
            crash_limit_of(limit),
        )
        .map(Some)
        .map_err(WakeUpPolicyRefused::Policy),
    }
}

/// The stored form of a crash limit of the recovery settings.
///
/// # Panics
///
/// When the limit is above `i16::MAX`: the manifest bounds it to 1 000.
fn crash_limit_of(limit: u32) -> i16 {
    match i16::try_from(limit) {
        Ok(limit) => limit,
        Err(refused) => panic!(
            "the wake-up crash limit {limit} of the manifest is above the stored smallint: \
             {refused}"
        ),
    }
}

/// The wake-up claims of a worker: each wake-up route of the registration
/// whose mode the children serve, with the priority of its queue; the
/// `ISOLATED` wake-up route of each workflow version; the versions it
/// serves with their declared mode.
#[derive(Debug, Clone, Default)]
pub(super) struct WakeUpClaimSetup {
    pub(super) routes: Vec<WakeUpClaimRouteInput>,
    pub(super) isolated_routes: HashMap<i32, i32>,
    pub(super) versions: RegisteredWorkflowVersions,
}

/// What the wake-up claim setup reads besides the registration.
pub(super) struct WakeUpSetupInputs<'a> {
    pub(super) plan: ClaimPlan,
    pub(super) queue_names: &'a QueueNames,
    /// The priority of each served queue, by name.
    pub(super) priorities: &'a HashMap<String, i16>,
    pub(super) definitions: &'a AppDefinitions,
}

/// The wake-up claim setup of `ids` with `inputs`. Pure.
pub(super) fn wake_up_claim_setup_of(
    ids: &RegisteredIds,
    inputs: &WakeUpSetupInputs<'_>,
) -> WakeUpClaimSetup {
    let served_classes = inputs.plan.served_classes();
    let mut setup = WakeUpClaimSetup {
        versions: served_versions(ids, inputs.definitions),
        ..WakeUpClaimSetup::default()
    };
    for (&(queue_id, version_id, mode), &route_id) in &ids.wake_up_routes {
        if !setup.versions.contains(version_id) {
            continue;
        }
        if mode == ExecutionMode::Isolated {
            let _first = setup.isolated_routes.insert(version_id, route_id);
        }
        let priority = inputs
            .queue_names
            .get(queue_id)
            .and_then(|name| inputs.priorities.get(name));
        if let (true, Some(&queue_priority)) =
            (served_classes.contains(&execution_of(mode)), priority)
        {
            setup.routes.push(WakeUpClaimRouteInput {
                route_id,
                workflow_version_id: version_id,
                queue_id,
                queue_priority,
                execution_mode: mode,
            });
        }
    }
    setup.routes.sort_by_key(|route| route.route_id);
    setup
}

/// The durable function versions of `definitions` that the registration
/// recorded, each with its declared mode. Pure.
fn served_versions(
    ids: &RegisteredIds,
    definitions: &AppDefinitions,
) -> RegisteredWorkflowVersions {
    RegisteredWorkflowVersions::from_ids(
        definitions
            .workflow_versions
            .iter()
            .filter(|version| runs_on_this_worker(definitions, &version.workflow_name))
            .filter_map(|version| {
                ids.workflow_versions
                    .get(&(version.workflow_name.clone(), version.version))
                    .map(|&version_id| (version_id, version.execution_mode))
            }),
    )
}

/// Whether the wake-ups of workflow `name` of `definitions` run on this
/// worker: a durable function's do; a graph's do not. Pure.
fn runs_on_this_worker(definitions: &AppDefinitions, name: &str) -> bool {
    definitions
        .workflows
        .iter()
        .find(|workflow| workflow.name == name)
        .is_some_and(|workflow| match workflow.form {
            WorkflowForm::DurableFunction => true,
            WorkflowForm::Graph => false,
        })
}

/// The execution modes whose routes the budget `budget` of `plan` claims,
/// in the order of [`ExecutionClass::ALL`]. Pure.
pub(super) fn modes_of_budget(plan: ClaimPlan, budget: ExecutionClass) -> Vec<ExecutionMode> {
    plan.served_by(budget)
        .into_iter()
        .map(|class| match class {
            ExecutionClass::Isolated => ExecutionMode::Isolated,
            ExecutionClass::SharedAsync => ExecutionMode::SharedAsync,
            ExecutionClass::SharedThread => ExecutionMode::SharedThread,
        })
        .collect()
}
