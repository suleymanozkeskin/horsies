//! The rule that the worker serves every execution mode that the definitions
//! use.
//!
//! A queued task and a workflow version run in one execution mode. A worker
//! profile serves a mode when it runs children of that mode, or, for a shared
//! mode, when it runs isolated children (the claim plan routes the shared
//! rows to the isolated budget). A mode with no route is not claimed by the
//! worker, so its rows wait for another worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::Found;
use crate::broker::registries::ExecutionMode;
use crate::check::CheckProblemCode;
use crate::core::config::queue::DEFAULT_QUEUE_NAME;
use crate::core::config::worker_profile::ProfileRequest;
use crate::worker::executor::slots::route::{ClaimPlan, ClaimRoute};
use crate::worker::from_manifest::AppDefinitions;
use crate::worker_manifest::{
    Isolated, Queues, SharedAsync, SharedThread, WorkerManifest, WorkerProfileManifest,
};

/// How many definition names the detail of one problem lists.
const DEFINITION_NAMES_LISTED: usize = 3;

/// Which execution modes a definition on a served queue needs, with the
/// names of the definitions of each mode.
struct ModeNeeds {
    isolated: Vec<String>,
    shared_async: Vec<String>,
    shared_thread: Vec<String>,
}

impl ModeNeeds {
    fn names_of(&mut self, mode: ExecutionMode) -> &mut Vec<String> {
        match mode {
            ExecutionMode::Isolated => &mut self.isolated,
            ExecutionMode::SharedAsync => &mut self.shared_async,
            ExecutionMode::SharedThread => &mut self.shared_thread,
        }
    }
}

/// The claim plan of the children that a profile starts. Pure.
fn claim_plan_of(profile: &WorkerProfileManifest) -> ClaimPlan {
    let isolated = match profile.isolated {
        Isolated::Children { .. } => 1,
        Isolated::NoChildren => 0,
    };
    let shared_async = match profile.shared_async {
        SharedAsync::Children { .. } => 1,
        SharedAsync::NoChildren => 0,
    };
    let shared_thread = match profile.shared_thread {
        SharedThread::Children { .. } => 1,
        SharedThread::NoChildren => 0,
    };
    ClaimPlan::for_children(isolated, shared_async, shared_thread)
}

fn queue_is_served(queues: &Queues, queue_name: &str) -> bool {
    match queues {
        Queues::Default => queue_name == DEFAULT_QUEUE_NAME,
        Queues::Custom { queues } => queues.iter().any(|queue| queue.name == queue_name),
    }
}

/// The modes of the queued tasks and workflow versions on a queue that the
/// worker serves. Pure.
fn needs_of(defs: &AppDefinitions, queues: &Queues) -> ModeNeeds {
    let mut needs = ModeNeeds {
        isolated: Vec::new(),
        shared_async: Vec::new(),
        shared_thread: Vec::new(),
    };
    for task in &defs.tasks {
        if let (Some(queue), Some(mode)) = (task.queue_name(), task.execution_mode()) {
            if queue_is_served(queues, queue) {
                needs.names_of(mode).push(format!("task {}", task.name));
            }
        }
    }
    for version in &defs.workflow_versions {
        if queue_is_served(queues, &version.wake_up_queue) {
            needs.names_of(version.execution_mode).push(format!(
                "workflow {} version {}",
                version.workflow_name, version.version
            ));
        }
    }
    needs
}

fn problem_of_mode(
    profile_name: &str,
    mode: ExecutionMode,
    names: &[String],
    found: &mut Found,
) {
    let listed: Vec<&str> = names
        .iter()
        .take(DEFINITION_NAMES_LISTED)
        .map(String::as_str)
        .collect();
    let more = names.len().saturating_sub(DEFINITION_NAMES_LISTED);
    found.add(
        CheckProblemCode::WorkerHasNoSeatForTaskMode,
        &format!("worker profile {profile_name}"),
        &format!(
            "the profile runs no child for the mode {mode}, and no isolated child serves it; \
             {count} definition(s) need it: {listed}{more}",
            count = names.len(),
            listed = listed.join(", "),
            more = if more == 0 {
                String::new()
            } else {
                format!(" and {more} more")
            },
        ),
    );
}

/// Adds a problem for each execution mode that the definitions on a served
/// queue use and that the profile in use cannot serve. A profile that the
/// start names is the one in use; with no profile named, every profile is
/// checked. Adds nothing for a profile name that the manifest does not hold:
/// the profile selection refuses it.
pub(super) fn mode_problems(manifest: &WorkerManifest, defs: &AppDefinitions, found: &mut Found) {
    let needs = needs_of(defs, &manifest.claim.queues);
    let profiles: Vec<(&String, &WorkerProfileManifest)> = match &manifest.profile {
        ProfileRequest::Named { name } => manifest
            .profiles
            .get_key_value(name)
            .into_iter()
            .collect(),
        ProfileRequest::NotGiven => manifest.profiles.iter().collect(),
    };
    for (name, profile) in profiles {
        let plan = claim_plan_of(profile);
        for (mode, names) in [
            (ExecutionMode::Isolated, &needs.isolated),
            (ExecutionMode::SharedAsync, &needs.shared_async),
            (ExecutionMode::SharedThread, &needs.shared_thread),
        ] {
            match (plan.route(mode), names.is_empty()) {
                (ClaimRoute::NotServed, false) => problem_of_mode(name, mode, names, found),
                (ClaimRoute::NotServed, true) | (ClaimRoute::ServedBy(_), _) => {}
            }
        }
    }
}
