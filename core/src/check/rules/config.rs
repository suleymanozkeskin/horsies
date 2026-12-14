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
use crate::check::CheckProblemCode;
use crate::client::{ClientConfigData, ConnectInputs, ConnectInputsRefused, WorkerChoice};
use crate::core::PostgresConfigError;
use crate::worker::from_manifest::AppDefinitions;
use crate::worker_manifest::{
    ClusterWideCap, CustomQueueManifest, Isolated, PoolMaxSize, QueueConcurrency, Queues,
    SharedAsync, SharedThread, WakeUpCrashLimitChoice, WorkerManifest, WorkerProfileManifest,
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

/// The problems of the worker of the config. A process with no worker or no
/// scheduler has none: the definitions are shared by every process of an app.
pub(crate) fn worker_problems(config: &ClientConfigData, defs: &AppDefinitions, found: &mut Found) {
    if let WorkerChoice::Worker(manifest) = &config.worker {
        recovery_problems(manifest, defs, found);
        claim_problems(manifest, found);
        for (name, profile) in &manifest.profiles {
            profile_problems(name, profile, found);
        }
    }
}

fn recovery_problems(manifest: &WorkerManifest, defs: &AppDefinitions, found: &mut Found) {
    let recovery = &manifest.recovery;
    let beat = recovery.beat_interval_ms.0.get();
    let self_stop = recovery.self_stop_after_ms.0.get();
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
    let slice = recovery.wake_up_time_slice_ms.0.get();
    let linger = recovery.wake_up_linger_ms.0.get();
    let limit = recovery.wake_up_time_limit_ms.0.get();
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

/// The problems of the custom queues that the worker serves: no queue, a name
/// outside its bound, a name declared twice, and a cap of 0.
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
        if let QueueConcurrency::Tasks { tasks } = queue.max_concurrency {
            if tasks.0.get() == 0 {
                found.add(
                    CheckProblemCode::ValueOutOfBound,
                    &owner,
                    "`max_concurrency` is 0 tasks; a cap is at least 1, and a queue pause stops \
                     the claims of a queue",
                );
            }
        }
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
    let steps = [
        match &profile.shared_async {
            SharedAsync::Children {
                pool,
                database_step_connections,
                ..
            } => Some((pool.max_size, database_step_connections.0.get())),
            SharedAsync::NoChildren => None,
        },
        match &profile.shared_thread {
            SharedThread::Children {
                pool,
                database_step_connections,
                ..
            } => Some((pool.max_size, database_step_connections.0.get())),
            SharedThread::NoChildren => None,
        },
    ];
    for (max_size, connections) in steps.into_iter().flatten() {
        if let PoolMaxSize::Connections { connections: pool } = max_size {
            if connections > pool.0.get() {
                found.add(
                    CheckProblemCode::DatabaseStepConnectionsAbovePoolSize,
                    &owner,
                    &format!(
                        "{connections} database step connections; the pool has {}",
                        pool.0.get()
                    ),
                );
            }
        }
    }
}
