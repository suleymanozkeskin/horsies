//! The static rules about the configuration of a client: the database
//! settings, the worker, the scheduler.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::{repeated, Found};
use super::names::name_in_bounds;
use crate::broker::registries::QUEUE_NAME_MAX_BYTES;
use crate::broker::PoolProfile;
use crate::check::declared::DeclaredDefinitions;
use crate::check::CheckProblemCode;
use crate::client::config::CheckedWorker;
use crate::client::{ClientConfigData, ConnectInputs, ConnectInputsRefused, WorkerChoice};
use crate::core::PostgresConfigError;
use crate::worker_manifest::{
    ClusterWideCap, CustomQueueManifest, Isolated, Queues, SharedAsync, SharedThread,
    WakeUpCrashLimitChoice, WorkerManifest, WorkerManifestParts, WorkerProfileManifest,
};

/// The code of a refusal of the database settings. A URL that cannot be parsed
/// has `DATABASE_URL_MALFORMED`; a session URL that is the database URL has
/// `POOLER_SESSION_URL_EQUALS_DATABASE_URL`; a setting outside its bound has
/// `VALUE_OUT_OF_BOUND`. Pure.
pub(crate) fn database_problem_code(refusal: &ConnectInputsRefused) -> CheckProblemCode {
    match refusal {
        ConnectInputsRefused::Url { .. } => CheckProblemCode::DatabaseUrlMalformed,
        ConnectInputsRefused::Sizing { .. } | ConnectInputsRefused::Duration { .. } => {
            CheckProblemCode::ValueOutOfBound
        }
        ConnectInputsRefused::Config(cause) => match cause {
            PostgresConfigError::InvalidUrlScheme(_)
            | PostgresConfigError::InvalidSessionUrlScheme(_) => {
                CheckProblemCode::DatabaseUrlMalformed
            }
            PostgresConfigError::SessionUrlIsTransactionPoolUrl => {
                CheckProblemCode::PoolerSessionUrlEqualsDatabaseUrl
            }
            PostgresConfigError::SocketValueOutOfBounds(_) => CheckProblemCode::ValueOutOfBound,
        },
    }
}

/// The parsed database settings, or the problem of the refusal.
///
/// The settings are those of the app connect of the client, whose pools are
/// producer pools (`ConnectingProcess::App`), also when the client has a
/// worker: the worker connects with the database of its own manifest.
pub(crate) fn database_problems(
    config: &ClientConfigData,
    found: &mut Found,
) -> Option<ConnectInputs> {
    match ConnectInputs::parse(&config.database, PoolProfile::Producer) {
        Ok(parsed) => Some(parsed),
        Err(refusal) => {
            found.add(
                database_problem_code(&refusal),
                "database",
                &refusal.to_string(),
            );
            None
        }
    }
}

/// The worker of the config with the manifest that its settings give, and
/// the problems of that manifest. A process with no worker has none: the
/// definitions are shared by every process of an app.
///
/// `connect` is the database settings of the config, parsed. A setting
/// that has no form in the manifest is `VALUE_OUT_OF_BOUND`, and the worker
/// is none. The worker serves the queues of the definitions. With queues or
/// cluster settings that the definitions rules refuse, the manifest (which
/// reads them) is not built and the worker is none: those rules report the
/// cause.
pub(crate) fn worker_problems(
    config: &ClientConfigData,
    connect: &ConnectInputs,
    defs: &DeclaredDefinitions,
    found: &mut Found,
) -> Option<CheckedWorker> {
    let WorkerChoice::Worker(settings) = &config.worker else {
        return Some(CheckedWorker::NoWorker);
    };
    // The definitions rules parse the same queues and cluster settings and
    // report each refusal; this parse only reads them, so one cause gives one
    // problem.
    let mut reported_by_the_definitions_rules = Found::none();
    let queues = super::parse::checked_queues(&defs.queues, &mut reported_by_the_definitions_rules);
    let cluster = super::parse::checked_cluster_settings(
        &defs.cluster_settings,
        &mut reported_by_the_definitions_rules,
    );
    let (queues, cluster) = (queues?, cluster?);
    let parts = WorkerManifestParts {
        worker: settings,
        queues: &queues,
        database: &config.database,
        connect: connect.config(),
        app_databases: &config.app_databases,
        scheduler: &config.scheduler,
        telemetry: &config.telemetry,
        cluster: &cluster,
    };
    match WorkerManifest::of_settings(&parts) {
        Ok(manifest) => {
            recovery_problems(&manifest, defs, found);
            claim_problems(&manifest, found);
            super::modes::mode_problems(&manifest, defs, found);
            for (name, profile) in &manifest.profiles {
                profile_problems(name, profile, found);
            }
            Some(CheckedWorker::Worker(Box::new(manifest)))
        }
        Err(refused) => {
            found.add(
                CheckProblemCode::ValueOutOfBound,
                "worker",
                &refused.to_string(),
            );
            None
        }
    }
}

fn recovery_problems(manifest: &WorkerManifest, defs: &DeclaredDefinitions, found: &mut Found) {
    let recovery = &manifest.recovery;
    let beat = recovery.beat_interval_micros.0.get();
    let self_stop = recovery.self_stop_after_micros.0.get();
    if self_stop <= beat {
        found.add(
            CheckProblemCode::SelfStopNotAboveBeatInterval,
            "worker",
            &format!("self_stop_after is {self_stop} ms; the beat interval is {beat} ms"),
        );
    }
    match (
        &recovery.wake_up_crash_limit,
        defs.workflow_versions.is_empty(),
    ) {
        (WakeUpCrashLimitChoice::NotSet, false) => {
            found.add(
                CheckProblemCode::WorkflowPolicyMissing,
                "worker",
                "the definitions have workflows and the worker has no wake-up crash limit",
            );
            return;
        }
        (WakeUpCrashLimitChoice::NotSet, true) => return,
        (WakeUpCrashLimitChoice::Limit { .. }, _) => {}
    }
    let slice = recovery.wake_up_time_slice_micros.0.get();
    let linger = recovery.wake_up_linger_micros.0.get();
    let limit = recovery.wake_up_time_limit_micros.0.get();
    if slice.saturating_add(linger) >= limit {
        found.add(
            CheckProblemCode::WakeUpSliceAndLingerNotBelowTimeLimit,
            "worker",
            &format!("time slice {slice} ms plus linger {linger} ms is not below the time limit {limit} ms"),
        );
    }
}

fn claim_problems(manifest: &WorkerManifest, found: &mut Found) {
    let claim = &manifest.claim;
    if claim.prefetch_buffer.0.get() > 0
        && matches!(claim.cluster_wide_cap, ClusterWideCap::Tasks { .. })
    {
        found.add(
            CheckProblemCode::ClusterCapWithPrefetch,
            "worker",
            "a prefetch buffer above 0 cannot run with a cluster cap",
        );
    }
    if let Queues::Custom { queues } = &claim.queues {
        served_queue_problems(queues, found);
    }
}

/// The problems of the queues that the worker serves: no queue, a name
/// outside its bound, and a name declared twice. The parse of the
/// definitions owns the bounds of a priority and a cap.
fn served_queue_problems(queues: &[CustomQueueManifest], found: &mut Found) {
    if queues.is_empty() {
        found.add(
            CheckProblemCode::WorkerServesNoQueue,
            "worker",
            "the worker lists no queue; a worker serves at least one",
        );
    }
    for name in repeated(queues.iter().map(|queue| queue.name.as_str())) {
        found.add(
            CheckProblemCode::QueueNameRepeated,
            "queues",
            &format!("the queue `{name}` is declared more than once"),
        );
    }
    for queue in queues {
        let owner = format!("queue {}", queue.name);
        name_in_bounds(found, &owner, &queue.name, QUEUE_NAME_MAX_BYTES);
    }
}

fn profile_problems(name: &str, profile: &WorkerProfileManifest, found: &mut Found) {
    let owner = format!("worker profile {name}");
    let no_children = matches!(profile.isolated, Isolated::NoChildren)
        && matches!(profile.shared_async, SharedAsync::NoChildren)
        && matches!(profile.shared_thread, SharedThread::NoChildren);
    if no_children {
        found.add(
            CheckProblemCode::WorkerHasNoChildProcesses,
            &owner,
            "the profile starts no child process",
        );
    }
}
