//! The operation `CheckLive` (v9 `ops.check_live`): the checks of this build
//! against the live database.
//!
//! - The inputs come from the checked client: its definitions, its host code,
//!   its database settings, its worker and its app databases. The call takes
//!   no argument.
//! - Each separate app database gets a pool for the call, closed when the
//!   check ends. A database whose server or pool settings cannot be read is
//!   the finding `APP_DATABASE_UNREADABLE`, listed after the findings of the
//!   check.
//! - It reads and writes nothing else. No finding answers
//!   [`LiveCheck::Passed`]; one or more answer [`LiveCheck::Problems`]: the
//!   problems and the advisory findings, in the order of the checks.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use perennial_core_store::broker::installation::{InstallationQueryFailure, RecordedInstallation};
pub use perennial_core_store::broker::ops::refused_calls::RefusedCallsError;

use perennial_core_store::broker::outbox::AppOutbox;
use perennial_core_store::broker::pools::app_outbox_relay_pool;
use perennial_core_store::broker::registries::{RegistrationRequest, WorkerIdentity};

use crate::check::{
    CheckPassed, CheckedApp, DeclaredDefinitions, LiveCheckProblems, CHECK_PROBLEM_LIST_MAXIMUM,
};
use crate::client::{ConfigSites, Connected};
pub use crate::live_check::findings::ShortSample;
use crate::live_check::findings::{
    check_live, live_problems_of_all, CheckLiveError, DecodeSample, LiveCheckAnswer,
    LiveCheckInputs, LiveFinding, LiveSites, SeparateAppDatabaseConnection, DEFAULT_DECODE_SAMPLE,
};
use perennial_core_db::db::{ConnectionEnvironment, LoopWork};
use perennial_core_durable::host::AppCode;
use perennial_core_model::check_words::inputs::WakeUpTimeLimit;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, AppDatabases, SeparateAppDatabase,
};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::keys::key_horizon::{KeyHorizon, KEY_HORIZON_MIN_MICROS};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::{AppConfig, PostgresConfig};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, Failure, RefusalCode, StoredWhat, SubjectTarget,
};
use perennial_core_operations::client_calls::checked_settings::CheckedSettings;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::client_calls::refusal_of::database::defect;
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::commands::refusal_sets::SERVICE_CODES;
use perennial_core_operations::operations::commands::support::{open_pools, read_site};
use perennial_core_operations::operations::{
    CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_worker::worker::connection_fit::{
    AppDatabaseRelayConnections, ServerAddress, WorkerWorkloadKind,
};

/// The graph builders that a live check runs on the check inputs of the
/// builders: none. `CheckPassed.builders_run` counts the runs on check
/// inputs; the live check runs builders on the stored inputs of open runs
/// only.
pub const LIVE_CHECK_BUILDERS_RUN: u32 = 0;

/// The process name of the declaration that the live check compares. The
/// check registers nothing and reads no field of the worker identity.
const LIVE_CHECK_PROCESS_NAME: &str = "perennial-check-live";

/// The idempotency key horizon of the app config of a client with no worker.
/// The live check reads no key horizon; the config type needs one.
const KEY_HORIZON_NOT_READ: KeyHorizon = match KeyHorizon::from_micros(KEY_HORIZON_MIN_MICROS) {
    Ok(horizon) => horizon,
    Err(_) => panic!("the smallest key horizon is a valid horizon"),
};

/// What the live check answers: v9 `Ok[CheckPassed] | LiveCheckProblems`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveCheck {
    /// No problem and no finding.
    Passed(CheckPassed, LiveCheckReach),
    /// The problems and the advisory findings, at least one.
    Problems(LiveCheckProblems, LiveCheckReach),
}

/// What the live check read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveCheckReach {
    /// The installation of the database.
    pub installation: RecordedInstallation,
    /// The samples of stored values that the check could not fill inside its
    /// time bound, at most [`CHECK_PROBLEM_LIST_MAXIMUM`]. They are no problem
    /// and no finding.
    pub short_samples: Vec<ShortSample>,
}

/// The settings of the client that the live check compares with the
/// database.
#[derive(Clone)]
struct LiveCheckSettings {
    database: PostgresConfig,
    worker: CheckedWorker,
    app_databases: AppDatabases,
}

/// Runs the live checks of the client's build against its database.
#[derive(Clone)]
pub struct CheckLive {
    definitions: Arc<AppDefinitions>,
    code: Arc<AppCode>,
    declared: Arc<DeclaredDefinitions>,
    config_sites: ConfigSites,
    settings: LiveCheckSettings,
}

impl CheckLive {
    /// The live check of the client of `settings` and `app`. Pure.
    pub fn of_client(settings: &CheckedSettings, app: &CheckedApp) -> CheckLive {
        CheckLive {
            definitions: Arc::clone(settings.definitions()),
            code: Arc::clone(&app.code),
            declared: Arc::clone(&app.declared),
            config_sites: app.config_sites.clone(),
            settings: LiveCheckSettings {
                database: settings.config().connect().config().clone(),
                worker: settings.config().worker().clone(),
                app_databases: settings.config().app_databases.app_databases(),
            },
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for CheckLive {}

impl CoreOperation for CheckLive {
    const CALL: CallName = CallName::CheckLive;
    const REFUSALS: &'static [RefusalCode] = SERVICE_CODES;
    type Answer = LiveCheck;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    /// Reads the database and the separate app databases. Writes nothing.
    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, LiveCheck> {
        Box::pin(self.check(on))
    }
}

impl CheckLive {
    async fn check(self, on: &Connected) -> Result<LiveCheck, Failure> {
        let site = read_site(CallName::CheckLive);
        let pools = open_pools(on, &site)?;
        let declared = declared_of(&self.definitions);
        let config = app_config_of(&self.settings, &self.definitions)?;
        let sample = DecodeSample::new(DEFAULT_DECODE_SAMPLE).map_err(|_| {
            defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::ConstantOutsideItsBound,
                },
                CoreComponent::Dispatch,
            )
        })?;
        let separate = SeparateDatabases::connect(&self.settings);
        let inputs = LiveCheckInputs {
            declared: &declared,
            config: &config,
            workload: workload_of(&self.definitions),
            codec: Some(on.codec().as_ref()),
            sample,
            separate_databases: &separate.reachable,
            host: &self.code,
            wake_up_time_limit: wake_up_time_limit_of(&self.settings.worker),
        };
        let answer = check_live(pools.main(), on.statement_log(), &inputs).await;
        separate.close();
        let answer = answer.map_err(|error| error.failure(&site))?;
        let sites = LiveSites::of(&self.declared, &self.config_sites);
        Ok(live_check_of(
            answer,
            separate.unreadable,
            definition_count(&self.definitions),
            &sites,
        ))
    }
}

/// The answer of a live check: its findings, then the findings of the app
/// databases that could not be reached. Pure.
pub(crate) fn live_check_of(
    answer: LiveCheckAnswer,
    unreadable: Vec<LiveFinding>,
    definitions: u32,
    sites: &LiveSites<'_>,
) -> LiveCheck {
    let (mut findings, installation, mut short_samples) = match answer {
        LiveCheckAnswer::Passed {
            installation,
            short_samples,
        } => (Vec::new(), installation, short_samples),
        LiveCheckAnswer::Problems {
            findings,
            installation,
            short_samples,
        } => (findings, installation, short_samples),
    };
    findings.extend(unreadable);
    // The log of the check names each short sample; the answer holds as many as
    // a list of problems.
    short_samples.truncate(CHECK_PROBLEM_LIST_MAXIMUM);
    let reach = LiveCheckReach {
        installation,
        short_samples,
    };
    match live_problems_of_all(&findings, sites) {
        Some(problems) => LiveCheck::Problems(problems, reach),
        None => LiveCheck::Passed(
            CheckPassed {
                definitions,
                builders_run: LIVE_CHECK_BUILDERS_RUN,
                findings: Vec::new(),
                defaults: Vec::new(),
            },
            reach,
        ),
    }
}

/// The definitions that the check reads: the tasks, the workflow versions
/// and the code schedules, as `check` counts them. Pure.
fn definition_count(definitions: &AppDefinitions) -> u32 {
    let count = definitions.tasks.len()
        + definitions.workflow_versions.len()
        + definitions.code_schedules.listed().len();
    u32::try_from(count).unwrap_or(u32::MAX)
}

/// The declaration of this build in the form that the check compares. The
/// check reads the definition lists and the cluster settings; it reads no
/// worker identity, no prefetch buffer and no queue, so those name the check
/// and are empty. Pure.
fn declared_of(definitions: &AppDefinitions) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 0,
            hostname: String::new(),
            process_name: LIVE_CHECK_PROCESS_NAME.to_owned(),
            capabilities: Vec::new(),
            death_span: Duration::ZERO,
            settle_span: Duration::ZERO,
            claim_lease: Duration::ZERO,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: definitions.retention_classes.clone(),
        error_codes: definitions.error_codes.clone(),
        queues: Vec::new(),
        run_limits: definitions.run_limits.clone(),
        tasks: definitions.tasks.clone(),
        workflows: definitions.workflows.clone(),
        workflow_versions: definitions.workflow_versions.clone(),
        code_schedules: definitions.code_schedules.clone(),
        cluster_settings: definitions.cluster_settings.clone(),
    }
}

/// The app config that the server checks read: the database settings, the
/// worker profiles, the batches at once and the lock entries kept for other
/// apps.
///
/// Errors: the defect of a batch count below zero, which the check of the
/// client refuses.
fn app_config_of(
    settings: &LiveCheckSettings,
    definitions: &AppDefinitions,
) -> Result<AppConfig, Failure> {
    let batches_at_once =
        u32::try_from(definitions.cluster_settings.batches_at_once).map_err(|_| {
            defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::WorkerSettingsRefusedAfterCheck,
                },
                CoreComponent::Dispatch,
            )
        })?;
    let (horizon, profiles) = match &settings.worker {
        CheckedWorker::Worker(manifest) => {
            (manifest.idempotency_key_horizon, manifest.config_profiles())
        }
        CheckedWorker::NoWorker => (KEY_HORIZON_NOT_READ, BTreeMap::new()),
    };
    let mut config = AppConfig::from_database_url(settings.database.database_url.clone(), horizon);
    config.database = settings.database.clone();
    config.app_databases = settings.app_databases.clone();
    config.worker_profiles = profiles;
    config.batches_at_once = batches_at_once;
    config.lock_entries_for_other_apps = definitions.cluster_settings.lock_entries_for_other_apps;
    Ok(config)
}

/// What the child processes of a worker of this build serve: workflows when
/// the definitions hold a workflow version. Pure.
fn workload_of(definitions: &AppDefinitions) -> WorkerWorkloadKind {
    match definitions.workflow_versions.is_empty() {
        true => WorkerWorkloadKind::TasksOnly,
        false => WorkerWorkloadKind::WithWorkflows,
    }
}

/// The wake-up time limit of the worker of the client, or none without a
/// worker. Pure.
fn wake_up_time_limit_of(worker: &CheckedWorker) -> WakeUpTimeLimit {
    match worker {
        CheckedWorker::Worker(manifest) => WakeUpTimeLimit::OfWorker(Duration::from_micros(
            manifest.recovery.wake_up_time_limit_micros.0.get(),
        )),
        CheckedWorker::NoWorker => WakeUpTimeLimit::NoWorker,
    }
}

/// The separate app databases of the client: those with a pool for the
/// check, and the findings of those that cannot be reached.
struct SeparateDatabases {
    reachable: Vec<SeparateAppDatabaseConnection>,
    unreadable: Vec<LiveFinding>,
}

impl SeparateDatabases {
    /// A pool for each separate app database of `settings`. Builds the
    /// pools; opens no connection.
    fn connect(settings: &LiveCheckSettings) -> SeparateDatabases {
        let mut databases = SeparateDatabases {
            reachable: Vec::new(),
            unreadable: Vec::new(),
        };
        let environment = match ConnectionEnvironment::capture() {
            Ok(environment) => environment,
            Err(cause) => {
                for (database, _) in settings.app_databases.separate_entries() {
                    databases
                        .unreadable
                        .push(unreadable(database, cause.to_string()));
                }
                return databases;
            }
        };
        for (database, declared) in settings.app_databases.separate_entries() {
            match connection_of(database, declared, &settings.database, &environment) {
                Ok(connection) => databases.reachable.push(connection),
                Err(finding) => databases.unreadable.push(finding),
            }
        }
        databases
    }

    /// Closes the pool of every reachable database.
    fn close(&self) {
        for connection in &self.reachable {
            connection.pool.close();
        }
    }
}

fn unreadable(database: &AppDatabaseName, cause: String) -> LiveFinding {
    LiveFinding::AppDatabaseUnreadable {
        database: database.clone(),
        cause,
    }
}

/// The connection of the check to the separate app database `database`.
///
/// Errors: the finding `APP_DATABASE_UNREADABLE` when the server of its URL
/// or its pool settings cannot be read.
fn connection_of(
    database: &AppDatabaseName,
    declared: &SeparateAppDatabase,
    config: &PostgresConfig,
    environment: &ConnectionEnvironment,
) -> Result<SeparateAppDatabaseConnection, LiveFinding> {
    let url = declared.database_url();
    let server = ServerAddress::of_url(url, environment)
        .map_err(|cause| unreadable(database, cause.to_string()))?;
    let pool = app_outbox_relay_pool(url, config, LoopWork::NoLoops, environment)
        .map_err(|cause| unreadable(database, cause.to_string()))?;
    Ok(SeparateAppDatabaseConnection {
        database: database.clone(),
        outbox: AppOutbox::of_declaration(database.clone(), declared),
        pool,
        server,
        relay: AppDatabaseRelayConnections::of(database.clone(), declared.relay_wake()),
    })
}

impl RefusalOf for CheckLiveError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            CheckLiveError::Broker(broker) => broker.failure(site),
            CheckLiveError::Workers(workers) => workers.failure(site),
            CheckLiveError::Installation(failure) => failure.failure(site),
            CheckLiveError::RefusedCalls(error) => match error {
                RefusedCallsError::StoredRefusal { .. } => defect(
                    DefectCause::StoredValueCorrupt {
                        what: StoredWhat::RowShape,
                    },
                    CoreComponent::Conversion,
                ),
                RefusedCallsError::Broker(broker) => broker.failure(site),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::check::CheckProblemCode;

    fn short_sample() -> ShortSample {
        ShortSample {
            values_of: "task rare".to_owned(),
            judged: 1,
            wanted: 25,
            rows_read: 4_000_000,
        }
    }

    /// A short sample is no finding: the check still answers `Passed`, and the
    /// answer names the sample.
    #[test]
    fn a_live_check_with_no_finding_answers_passed_with_the_count_of_the_definitions_and_its_short_samples(
    ) {
        let answer = live_check_of(
            LiveCheckAnswer::Passed {
                installation: RecordedInstallation::Recorded(
                    perennial_core_store::broker::installation::InstallationId::from_uuid(
                        uuid::Uuid::nil(),
                    ),
                ),
                short_samples: vec![short_sample()],
            },
            Vec::new(),
            3,
            &LiveSites::empty(),
        );
        assert_eq!(
            answer,
            LiveCheck::Passed(
                CheckPassed {
                    definitions: 3,
                    builders_run: LIVE_CHECK_BUILDERS_RUN,
                    findings: Vec::new(),
                    defaults: Vec::new(),
                },
                LiveCheckReach {
                    installation: RecordedInstallation::Recorded(
                        perennial_core_store::broker::installation::InstallationId::from_uuid(
                            uuid::Uuid::nil()
                        )
                    ),
                    short_samples: vec![short_sample()],
                },
            )
        );
    }

    fn definitions_keeping_free(lock_entries_for_other_apps: u32) -> AppDefinitions {
        AppDefinitions {
            queues: Vec::new(),
            retention_classes: Vec::new(),
            error_codes: Vec::new(),
            run_limits: Vec::new(),
            tasks: Vec::new(),
            workflows: Vec::new(),
            workflow_versions: Vec::new(),
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings:
                perennial_core_model::core::declarations::ClusterSettingsDeclaration {
                    stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(8_388_608),
                    cluster_cap: None,
                    worker_snapshot_days: 7,
                    incident_record_days: 30,
                    request_record_days: 1,
                    batches_at_once: 6,
                    lock_entries_for_other_apps,
                    suspected_tasks:
                        perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
                },
        }
    }

    #[test]
    fn the_app_config_of_the_live_check_keeps_the_lock_entries_that_the_definitions_declare() {
        let settings = LiveCheckSettings {
            database: PostgresConfig::from_database_url("postgresql://u@h/d"),
            worker: CheckedWorker::NoWorker,
            app_databases: AppDatabases::default(),
        };
        for declared in [0, 250, 4_000] {
            let config = app_config_of(&settings, &definitions_keeping_free(declared))
                .expect("a config of valid definitions");
            assert_eq!(config.lock_entries_for_other_apps, declared);
            assert_eq!(config.batches_at_once, 6);
        }
    }

    #[test]
    fn an_app_database_that_cannot_be_reached_makes_a_passed_check_answer_its_problem() {
        let database = AppDatabaseName::parse("orders").expect("a name");
        let answer = live_check_of(
            LiveCheckAnswer::Passed {
                installation: RecordedInstallation::NotRecorded,
                short_samples: Vec::new(),
            },
            vec![unreadable(&database, "no server".to_owned())],
            0,
            &LiveSites::empty(),
        );
        let LiveCheck::Problems(problems, _) = answer else {
            panic!("an unreadable app database is a problem, got {answer:?}")
        };
        let codes: Vec<CheckProblemCode> = problems
            .problems
            .problems()
            .iter()
            .map(|problem| problem.code)
            .collect();
        assert_eq!(codes, vec![CheckProblemCode::AppDatabaseUnreadable]);
    }
}
