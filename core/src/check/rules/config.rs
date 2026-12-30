//! The static rules about the configuration of a client: the database
//! settings, the app databases, the worker, the scheduler, the telemetry.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use super::found::Found;
use crate::check::CheckProblemCode;
use crate::check::DefinitionSite;
use crate::client::{
    ClientConfigData, ConfigSites, ConnectInputs, ConnectInputsRefused, OtlpEndpoint,
    SchedulerSettings, WorkerChoice,
};
use perennial_core_db::db::{parse_connection_url, ConnectionEnvironment};
use perennial_core_model::check_words::declared::{DeclaredCodeSchedules, DeclaredDefinitions};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseManifest, AppDatabaseName, AppDatabaseNameRefused, AppDatabasesManifest,
    RelayWakeManifest, APP_DATABASE_NAME_MAX_BYTES, MAX_APP_DATABASES,
};
use perennial_core_model::core::config::worker_profile::{
    is_valid_profile_name, PROFILE_NAME_MAX_BYTES,
};
use perennial_core_model::core::PostgresConfigError;
use perennial_core_model::worker_manifest::{
    scheduler_refusals, BeatAndSelfStopAfter, ClaimSection, ClusterWideCap, CustomQueueManifest,
    Isolated, Queues, RecoveryManifest, SharedAsync, SharedThread, WakeUpCrashLimitChoice,
    WorkerClaimManifest, WorkerManifest, WorkerManifestParts, WorkerProfileManifest,
    WorkerSections, WorkerSettingCause, WorkerSettingField, WorkerSettingRefused,
};
use perennial_core_operations::client_calls::config::{CheckedWorker, DurationSettingRefused};
use perennial_core_store::broker::PoolProfile;
use perennial_core_worker::worker::otlp::check_endpoint;

/// The code of a refusal of the database settings. A URL that cannot be parsed
/// has `DATABASE_URL_MALFORMED`; a session URL that is the database URL has
/// `POOLER_SESSION_URL_EQUALS_DATABASE_URL`; a length with a part below a
/// microsecond has `DURATION_NOT_WHOLE_MICROSECONDS`; a setting outside its
/// bound has `VALUE_OUT_OF_BOUND`. Pure.
pub(crate) fn database_problem_code(refusal: &ConnectInputsRefused) -> CheckProblemCode {
    match refusal {
        ConnectInputsRefused::Url { .. } => CheckProblemCode::DatabaseUrlMalformed,
        ConnectInputsRefused::Duration { cause, .. } => match cause {
            DurationSettingRefused::NotWholeUnits => CheckProblemCode::DurationNotWholeMicroseconds,
            DurationSettingRefused::AboveMaximum { .. } => CheckProblemCode::ValueOutOfBound,
            DurationSettingRefused::NotAboveZero => CheckProblemCode::DurationNotAboveZero,
        },
        ConnectInputsRefused::Sizing { .. } => CheckProblemCode::ValueOutOfBound,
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
                config.sites.database.location(),
            );
            None
        }
    }
}

/// One refused setting of a declared app database.
struct AppDatabaseRefused<'a> {
    name: &'a str,
    code: CheckProblemCode,
    detail: String,
}

/// The URLs that a worker connects to for the outbox relay of `entry`, each
/// with the name that a problem gives it. Pure.
fn app_database_urls(entry: &AppDatabaseManifest) -> Vec<(&'static str, &str)> {
    let AppDatabaseManifest::Separate {
        database_url,
        schema: _,
        relay_wake,
    } = entry
    else {
        return Vec::new();
    };
    let mut urls = vec![("URL", database_url.expose())];
    if let RelayWakeManifest::ListenOnSessionUrl { session_url } = relay_wake {
        urls.push(("relay session URL", session_url.expose()));
    }
    urls
}

/// The code of a refused app database name: `NAME_INVALID` for its length,
/// `NAME_TEXT_INVALID` for a character that the form does not allow. Pure.
const fn app_database_name_code(refused: AppDatabaseNameRefused) -> CheckProblemCode {
    match refused {
        AppDatabaseNameRefused::Empty | AppDatabaseNameRefused::TooLong { .. } => {
            CheckProblemCode::NameInvalid
        }
        AppDatabaseNameRefused::FirstNotLowercaseLetter
        | AppDatabaseNameRefused::InvalidByte { .. } => CheckProblemCode::NameTextInvalid,
    }
}

/// The refused settings of the declared app databases, in name order: a name
/// outside the rule of an app database name, and a URL that the parser of the
/// database URL of the client refuses. Pure.
fn app_database_refusals(
    entries: &BTreeMap<String, AppDatabaseManifest>,
) -> Vec<AppDatabaseRefused<'_>> {
    let mut refusals = Vec::new();
    for (name, entry) in entries {
        if let Err(refused) = AppDatabaseName::parse(name) {
            refusals.push(AppDatabaseRefused {
                name,
                code: app_database_name_code(refused),
                detail: format!(
                    "{refused}; an app database name is 1 to {APP_DATABASE_NAME_MAX_BYTES} \
                     bytes: a lowercase ASCII letter, then lowercase ASCII letters, digits or `_`"
                ),
            });
        }
        for (setting, url) in app_database_urls(entry) {
            if let Err(refused) = parse_connection_url(url, &ConnectionEnvironment::isolated()) {
                refusals.push(AppDatabaseRefused {
                    name,
                    code: CheckProblemCode::DatabaseUrlMalformed,
                    detail: format!("its {setting} is refused: {refused}"),
                });
            }
        }
    }
    refusals
}

/// The parsed app databases of the config, or none when one is refused: one
/// problem for each refused setting, at the site of its app database, and
/// `DEFINITION_LIST_ABOVE_MAXIMUM` for more than [`MAX_APP_DATABASES`]
/// entries.
///
/// # Panics
///
/// When no rule here refuses an entry and the set is refused: the set has no
/// rule that this function does not report.
pub(crate) fn app_database_problems(
    config: &ClientConfigData,
    found: &mut Found,
) -> Option<AppDatabasesManifest> {
    let entries = &config.app_databases;
    let refusals = app_database_refusals(entries);
    for refused in &refusals {
        found.add(
            refused.code,
            &format!("app database {}", refused.name),
            &refused.detail,
            config.sites.app_database(refused.name).location(),
        );
    }
    let above_maximum = entries.len() > MAX_APP_DATABASES;
    if above_maximum {
        found.add(
            CheckProblemCode::DefinitionListAboveMaximum,
            "app databases",
            &format!(
                "the config has {} app databases; the maximum is {MAX_APP_DATABASES}",
                entries.len()
            ),
            DefinitionSite::NotCaptured.location(),
        );
    }
    if above_maximum || !refusals.is_empty() {
        return None;
    }
    match AppDatabasesManifest::try_from(entries.clone()) {
        Ok(app_databases) => Some(app_databases),
        Err(refused) => {
            panic!("the app databases build when the check refuses none of them: {refused}")
        }
    }
}

/// The problem of a worker name that the state of the worker cannot store
/// ([`is_valid_profile_name`]): `NAME_INVALID` for its length, `NAME_TEXT_INVALID`
/// for a control character.
fn worker_name_problem(name: &str, worker_site: &DefinitionSite, found: &mut Found) {
    if is_valid_profile_name(name) {
        return;
    }
    let code = match name.is_empty() || name.len() > PROFILE_NAME_MAX_BYTES {
        true => CheckProblemCode::NameInvalid,
        false => CheckProblemCode::NameTextInvalid,
    };
    found.add(
        code,
        "worker",
        &format!(
            "a worker name is 1 to {PROFILE_NAME_MAX_BYTES} bytes with no control character; the \
             name is {name:?}"
        ),
        worker_site.location(),
    );
}

/// The problem of an OTLP trace endpoint to which no span can be sent. A
/// process with no worker has it too: a client exports the spans of its calls.
pub(crate) fn telemetry_problems(config: &ClientConfigData, found: &mut Found) {
    let OtlpEndpoint::Endpoint(endpoint) = &config.telemetry.otlp_trace else {
        return;
    };
    if let Err(unusable) = check_endpoint(endpoint) {
        found.add(
            CheckProblemCode::ValueOutOfBound,
            "telemetry",
            &unusable.to_string(),
            config.sites.telemetry.location(),
        );
    }
}

/// The code of the refusal of a worker setting, by its cause. Pure.
const fn worker_setting_code(cause: WorkerSettingCause) -> CheckProblemCode {
    match cause {
        WorkerSettingCause::OutsideBound { .. } => CheckProblemCode::ValueOutOfBound,
        WorkerSettingCause::NotAboveZero => CheckProblemCode::DurationNotAboveZero,
        WorkerSettingCause::NotWholeMicroseconds => CheckProblemCode::DurationNotWholeMicroseconds,
        WorkerSettingCause::NotWholeSeconds => CheckProblemCode::DurationNotWholeSeconds,
        WorkerSettingCause::NotUtf8 => CheckProblemCode::TextNotUtf8,
    }
}

/// The subject of the problem of a refused setting: the scheduler for its
/// check interval, else the worker, or for a non-UTF-8 text the worker and the
/// setting that holds the text. Pure.
fn setting_subject(refused: &WorkerSettingRefused) -> String {
    let is_scheduler = matches!(refused.field, WorkerSettingField::SchedulerCheckInterval);
    match (is_scheduler, refused.cause) {
        (true, _) => "scheduler".to_owned(),
        (false, WorkerSettingCause::NotUtf8) => format!("worker {}", refused.field),
        (
            false,
            WorkerSettingCause::OutsideBound { .. }
            | WorkerSettingCause::NotWholeSeconds
            | WorkerSettingCause::NotWholeMicroseconds
            | WorkerSettingCause::NotAboveZero,
        ) => "worker".to_owned(),
    }
}

/// Adds to `found` one problem for each refused setting in `refusals`, with the
/// code of its cause. Pure but for `found`.
fn add_setting_problems(refusals: &[WorkerSettingRefused], sites: &ConfigSites, found: &mut Found) {
    for refused in refusals {
        let site = match refused.field {
            WorkerSettingField::SchedulerCheckInterval => &sites.scheduler,
            WorkerSettingField::Isolated(_)
            | WorkerSettingField::SharedAsync(_)
            | WorkerSettingField::SharedThread(_)
            | WorkerSettingField::Workflows(_)
            | WorkerSettingField::PrefetchBuffer
            | WorkerSettingField::ChildProcessStart
            | WorkerSettingField::ClaimLease
            | WorkerSettingField::BeatInterval
            | WorkerSettingField::SelfStopAfter
            | WorkerSettingField::LivenessMargin
            | WorkerSettingField::ShutdownWaitLimit
            | WorkerSettingField::Queue { .. }
            | WorkerSettingField::LaunchCommand
            | WorkerSettingField::PreloadCommand
            | WorkerSettingField::Cluster(_) => &sites.worker,
        };
        found.add(
            worker_setting_code(refused.cause),
            &setting_subject(refused),
            &refused.to_string(),
            site.location(),
        );
    }
}

/// The worker of the config with the manifest that its settings give, and
/// the problems of its settings. A process with no worker has none: the
/// definitions are shared by every process of an app. Its scheduler is still
/// checked: the check interval is refused outside whole seconds from 1 to 60
/// with or without a worker.
///
/// Every section of the settings is built on its own and its rules run on
/// it, so a refused section, refused database settings (`connect` is none),
/// refused app databases (`app_databases` is none) or refused queues or
/// cluster settings of the definitions hide no problem of another section.
/// The worker serves the queues of the definitions; the definitions rules
/// report a refusal of those queues and of the cluster settings, which this
/// rule only reads. The worker is none when a setting of its manifest has no
/// form there. A refused name has one, so the manifest of that worker still
/// serves the rules that read it.
///
/// # Panics
///
/// When every section is built and the manifest of the same settings is
/// refused: the sections and the manifest are built by the same functions.
pub(crate) fn worker_problems(
    config: &ClientConfigData,
    connect: Option<&ConnectInputs>,
    app_databases: Option<&AppDatabasesManifest>,
    defs: &DeclaredDefinitions,
    found: &mut Found,
) -> Option<CheckedWorker> {
    let WorkerChoice::Worker(settings) = &config.worker else {
        add_setting_problems(&scheduler_refusals(&config.scheduler), &config.sites, found);
        return Some(CheckedWorker::NoWorker);
    };
    worker_name_problem(&settings.name, &config.sites.worker, found);
    // The definitions rules parse the same queues and cluster settings and
    // report each refusal; this parse only reads them, so one cause gives one
    // problem.
    let mut reported_by_the_definitions_rules = Found::none();
    let queues = super::parse::checked_queues(&defs.queues, &mut reported_by_the_definitions_rules);
    let cluster = super::parse::checked_cluster_settings(
        &defs.cluster_settings,
        &mut reported_by_the_definitions_rules,
    );
    let definitions = queues.as_deref().zip(cluster.as_ref());
    let steps = super::modes::database_step_modes(defs, config.database.pool_size);
    let sections = WorkerSections::of(settings, &config.scheduler, definitions, steps);
    let refusals = sections.refusals();
    add_setting_problems(&refusals, &config.sites, found);
    section_problems(&settings.name, &sections, defs, &config.sites.worker, found);
    super::modes::database_step_problems(settings, defs, &config.sites.worker, found);
    scheduler_finding(&settings.name, config, &defs.code_schedules, found);
    let (Some(connect), Some(app_databases), Some((queues, cluster)), true) =
        (connect, app_databases, definitions, refusals.is_empty())
    else {
        return None;
    };
    let parts = WorkerManifestParts {
        database_steps: steps,
        worker: settings,
        queues,
        database: &config.database,
        connect: connect.config(),
        app_databases,
        scheduler: &config.scheduler,
        telemetry: &config.telemetry,
        cluster,
    };
    match WorkerManifest::of_settings(&parts) {
        Ok(manifest) => Some(CheckedWorker::Worker(Box::new(manifest))),
        Err(refused) => panic!(
            "the worker manifest builds when each of its sections builds; it refused {refused}"
        ),
    }
}

/// `WORKER_HAS_NO_SCHEDULER`, a finding, for a worker with no scheduler whose
/// definitions list a schedule. It blocks nothing: a worker lists every
/// schedule of its set, because its start deletes the ones that it does not
/// list, and another worker can be the one that fires them.
fn scheduler_finding(
    profile_name: &str,
    config: &ClientConfigData,
    code_schedules: &DeclaredCodeSchedules,
    found: &mut Found,
) {
    match config.scheduler {
        SchedulerSettings::NoScheduler => {}
        SchedulerSettings::RunScheduler { .. } => return,
    }
    let DeclaredCodeSchedules::Set(set) = code_schedules else {
        return;
    };
    let count = set.schedules.len();
    if count == 0 {
        return;
    }
    found.add_finding(
        CheckProblemCode::WorkerHasNoScheduler,
        &format!("worker profile {profile_name}"),
        &format!(
            "the schedule set {set_name} lists {count} schedule(s), and the app has no scheduler: \
             they do not fire on this worker",
            set_name = set.name,
        ),
        config.sites.worker.location(),
    );
}

/// The rules of the worker that read its sections, each on the sections that
/// were built: the recovery, the claim, the profile, and the execution modes
/// (which read the profile and the served queues).
fn section_problems(
    profile_name: &str,
    sections: &WorkerSections,
    defs: &DeclaredDefinitions,
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    beat_and_self_stop_problems(&sections.beat_and_self_stop, worker_site, found);
    if let Ok(recovery) = &sections.recovery {
        recovery_problems(recovery, defs, worker_site, found);
    }
    if let ClaimSection::Built(claim) = &sections.claim {
        claim_problems(claim, worker_site, found);
    }
    if let Ok(profile) = &sections.profile {
        profile_problems(profile_name, profile, worker_site, found);
    }
    if let (Ok(profile), ClaimSection::Built(claim)) = (&sections.profile, &sections.claim) {
        super::modes::mode_problems(
            profile_name,
            profile,
            &claim.queues,
            defs,
            worker_site,
            found,
        );
    }
}

/// A microsecond value formatted with its real unit. Pure.
fn format_micros(value: u64) -> String {
    format!("{value} microseconds")
}

/// `SELF_STOP_NOT_ABOVE_BEAT_INTERVAL` for a self-stop time that is not
/// above the beat interval. Runs whenever both settings are inside their
/// bounds, also when another setting of the recovery section is refused.
fn beat_and_self_stop_problems(
    pair: &BeatAndSelfStopAfter,
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    let BeatAndSelfStopAfter::Both { beat, self_stop } = pair else {
        return;
    };
    let (beat, self_stop) = (beat.0.get(), self_stop.0.get());
    if self_stop <= beat {
        found.add(
            CheckProblemCode::SelfStopNotAboveBeatInterval,
            "worker",
            &format!(
                "self_stop_after is {}; the beat interval is {}",
                format_micros(self_stop),
                format_micros(beat),
            ),
            worker_site.location(),
        );
    }
}

fn recovery_problems(
    recovery: &RecoveryManifest,
    defs: &DeclaredDefinitions,
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    match (
        &recovery.wake_up_crash_limit,
        defs.workflow_versions.is_empty(),
    ) {
        (WakeUpCrashLimitChoice::NotSet, false) => {
            found.add(
                CheckProblemCode::WorkflowPolicyMissing,
                "worker",
                "the definitions have workflows and the worker has no wake-up crash limit",
                worker_site.location(),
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
            &format!(
                "time slice {} plus linger {} is not below the time limit {}",
                format_micros(slice),
                format_micros(linger),
                format_micros(limit),
            ),
            worker_site.location(),
        );
    }
}

fn claim_problems(claim: &WorkerClaimManifest, worker_site: &DefinitionSite, found: &mut Found) {
    if claim.prefetch_buffer.0.get() > 0
        && matches!(claim.cluster_wide_cap, ClusterWideCap::Tasks { .. })
    {
        found.add(
            CheckProblemCode::ClusterCapWithPrefetch,
            "worker",
            "a prefetch buffer above 0 cannot run with a cluster cap",
            worker_site.location(),
        );
    }
    if let Queues::Custom { queues } = &claim.queues {
        served_queue_problems(queues, worker_site, found);
    }
}

/// `WORKER_SERVES_NO_QUEUE` for a worker that serves no queue. The worker
/// serves the queues of the definitions, whose rules own a queue name, a
/// name declared twice, a priority and a cap.
fn served_queue_problems(
    queues: &[CustomQueueManifest],
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    if queues.is_empty() {
        found.add(
            CheckProblemCode::WorkerServesNoQueue,
            "worker",
            "the worker lists no queue; a worker serves at least one",
            worker_site.location(),
        );
    }
}

fn profile_problems(
    name: &str,
    profile: &WorkerProfileManifest,
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    let owner = format!("worker profile {name}");
    let no_children = matches!(profile.isolated, Isolated::NoChildren)
        && matches!(profile.shared_async, SharedAsync::NoChildren)
        && matches!(profile.shared_thread, SharedThread::NoChildren);
    if no_children {
        found.add(
            CheckProblemCode::WorkerHasNoChildProcesses,
            &owner,
            "the profile starts no child process",
            worker_site.location(),
        );
    }
}
