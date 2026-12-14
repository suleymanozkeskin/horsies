//! Tests of the client types: the defaults table against the v9 text, the
//! parse of the database settings, the cache of registered names, the
//! connected scopes and the checked inputs.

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

use super::*;
use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::open_pools_for_test_url;
use crate::broker::registries::ClusterSettingsDeclaration;
use crate::broker::PoolProfile;
use crate::check::CheckedClient;
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::value_codec::NoValueCodec;
use crate::core::{PostgresConfig, PostgresConfigError};
use crate::db::{PoolRole, PoolSizingError};
use crate::host::{AppCode, AppCodeParts, WorkflowCode};
use crate::refusal::NameKind;
use crate::worker::executor::child_host::ChildStartHook;
use crate::worker::from_manifest::{AppCodec, AppDefinitions};
use crate::worker_manifest::SchedulerChoice;

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const DAY: Duration = Duration::from_secs(86_400);

/// The defaults that the three v9 files state, one literal for each.
///
/// `Database`: `pool_size` 5; `acquire_timeout` 30 s; `recycle_after` 30 min;
/// `tcp_user_timeout` 30 s. `Cluster`: `stored_value_limit_bytes` 8,388,608;
/// `repeat_records` 1 day; `worker_snapshots` 7 days; `incident_records` 30
/// days; `batches_at_once` 4; `lock_entries_for_other_apps` 1,000.
/// `WorkflowPolicy`: `wake_up_time_limit` 60 s; `wake_up_time_slice` 10 s;
/// `linger` 2 s. `Worker`: `claim_lease` 60 s; `beat_interval` 30 s;
/// `self_stop_after` 120 s; `liveness_margin` 30 s; `shutdown_wait_limit` 300
/// s. `Scheduler`: `check_interval` 1 s. A workflow: `max_steps_per_segment`
/// 1,000.
#[test]
fn the_defaults_table_equals_the_defaults_that_the_v9_files_state() {
    let defaults = CLIENT_DEFAULTS;
    assert_eq!(
        defaults.database,
        DatabaseDefaults {
            pool_size: 5,
            acquire_timeout: 30 * SECOND,
            recycle_after: 30 * MINUTE,
            tcp_user_timeout: 30 * SECOND,
        }
    );
    assert_eq!(
        defaults.cluster,
        ClusterDefaults {
            stored_value_limit_bytes: 8_388_608,
            repeat_records: DAY,
            worker_snapshots: 7 * DAY,
            incident_records: 30 * DAY,
            batches_at_once: 4,
            lock_entries_for_other_apps: 1_000,
        }
    );
    assert_eq!(
        defaults.workflow_policy,
        WorkflowPolicyDefaults {
            wake_up_time_limit: 60 * SECOND,
            wake_up_time_slice: 10 * SECOND,
            linger: 2 * SECOND,
        }
    );
    assert_eq!(
        defaults.worker,
        WorkerDefaults {
            claim_lease: 60 * SECOND,
            beat_interval: 30 * SECOND,
            self_stop_after: 120 * SECOND,
            liveness_margin: 30 * SECOND,
            shutdown_wait_limit: 300 * SECOND,
        }
    );
    assert_eq!(
        defaults.scheduler,
        SchedulerDefaults {
            check_interval: SECOND
        }
    );
    assert_eq!(defaults.workflow.max_steps_per_segment, 1_000);
}

#[test]
fn the_database_defaults_match_the_config_that_the_pools_are_built_from() {
    let config = PostgresConfig::from_database_url("postgresql://u@h/d");
    assert_eq!(config.pool_size, CLIENT_DEFAULTS.database.pool_size);
    assert_eq!(
        u64::from(config.pool_timeout_seconds),
        CLIENT_DEFAULTS.database.acquire_timeout.as_secs()
    );
}

fn url(text: &str) -> PostgresConfig {
    PostgresConfig::from_database_url(text)
}

#[test]
fn a_database_url_that_parses_gives_connect_inputs() {
    let inputs = ConnectInputs::parse_config(url("postgresql://u@h/d"), PoolProfile::Producer)
        .expect("a plain URL parses");
    assert_eq!(inputs.config().database_url, "postgresql://u@h/d");
    assert_eq!(inputs.profile(), PoolProfile::Producer);
}

#[test]
fn a_url_with_another_scheme_is_refused_as_a_config_rule() {
    let refused = ConnectInputs::parse_config(url("mysql://u@h/d"), PoolProfile::Producer)
        .expect_err("the scheme is refused");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Config(PostgresConfigError::InvalidUrlScheme(_))
    ));
}

#[test]
fn a_url_that_the_statement_layer_refuses_is_refused_with_its_pool_role() {
    let refused =
        ConnectInputs::parse_config(url("postgresql://u@h:notaport/d"), PoolProfile::Producer)
            .expect_err("the URL is refused");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Url {
            role: PoolRole::Main,
            ..
        }
    ));
}

#[test]
fn a_session_url_that_the_statement_layer_refuses_is_refused_with_the_session_role() {
    let mut config = url("postgresql://u@h/d");
    config.session_database = crate::core::config::SessionDatabase::Separate {
        url: "postgresql://u@h:notaport/d".to_owned(),
    };
    let refused =
        ConnectInputs::parse_config(config, PoolProfile::Producer).expect_err("the URL is refused");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Url {
            role: PoolRole::Session,
            ..
        }
    ));
}

#[test]
fn a_pool_size_of_zero_is_refused_as_a_sizing() {
    let mut config = url("postgresql://u@h/d");
    config.pool_size = 0;
    config.max_overflow = 0;
    let refused = ConnectInputs::parse_config(config, PoolProfile::Producer)
        .expect_err("the size is refused");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Sizing {
            role: PoolRole::Main,
            cause: PoolSizingError::SizeZero
        }
    ));
}

#[test]
fn an_otlp_endpoint_text_is_one_to_the_bound_bytes() {
    assert_eq!(
        OtlpEndpointText::new(String::new()),
        Err(OtlpEndpointRefused::Empty)
    );
    assert!(OtlpEndpointText::new("e".repeat(OTLP_ENDPOINT_MAXIMUM_BYTES)).is_ok());
    assert_eq!(
        OtlpEndpointText::new("e".repeat(OTLP_ENDPOINT_MAXIMUM_BYTES + 1)),
        Err(OtlpEndpointRefused::AboveMaximum {
            given: OTLP_ENDPOINT_MAXIMUM_BYTES + 1
        })
    );
}

#[test]
fn the_cache_of_names_keeps_an_id_for_a_name_of_its_kind() {
    let cache = RegisteredNameCache::with_capacity(2);
    assert!(cache.is_empty());
    assert_eq!(cache.lookup(NameKind::Task, "t.a"), None);
    assert_eq!(
        cache.remember(NameKind::Task, "t.a", RegistryId::new(7)),
        Remembered::Stored
    );
    assert_eq!(
        cache.lookup(NameKind::Task, "t.a").map(RegistryId::get),
        Some(7)
    );
    assert_eq!(cache.lookup(NameKind::Queue, "t.a"), None);
    assert_eq!(cache.len(), 1);
}

#[test]
fn the_cache_of_names_holds_at_most_the_names_of_the_definitions() {
    let cache = RegisteredNameCache::with_capacity(1);
    assert_eq!(
        cache.remember(NameKind::Task, "t.a", RegistryId::new(1)),
        Remembered::Stored
    );
    assert_eq!(
        cache.remember(NameKind::Task, "t.b", RegistryId::new(2)),
        Remembered::NotStoredAtCapacity { capacity: 1 }
    );
    assert_eq!(cache.lookup(NameKind::Task, "t.b"), None);
    assert_eq!(
        cache.remember(NameKind::Task, "t.a", RegistryId::new(9)),
        Remembered::Stored
    );
    assert_eq!(
        cache.lookup(NameKind::Task, "t.a").map(RegistryId::get),
        Some(9)
    );
    assert_eq!(cache.len(), 1);
}

#[test]
fn a_wake_up_child_scope_has_no_listener_and_its_pools_open() {
    let connected = Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/horsies_p4_c0_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
        3,
    );
    assert!(matches!(connected.listener(), ListenerAccess::NoListener));
    assert!(connected.open_pools().is_ok());
    assert_eq!(connected.statement_log(), StatementLog::Off);
    assert!(!connected.calls().is_cancelled());
    assert!(connected.names().is_empty());
}

#[tokio::test]
async fn a_client_scope_has_its_listener_its_pools_and_its_token() {
    let url = crate::test_support::migrated_database_url().await;
    let connected = Connected::for_test_url(&url, 3).await;
    assert!(matches!(connected.listener(), ListenerAccess::Listener(_)));
    assert!(connected.open_pools().is_ok());
    assert!(matches!(connected.scope(), ConnectedScope::Client(_)));
    connected.calls().cancel();
    assert!(connected.calls().is_cancelled());
    match connected.scope() {
        ConnectedScope::Client(connection) => {
            let _closed = connection.core().close().await;
        }
        ConnectedScope::WakeUpChild { .. } | ConnectedScope::WorkerParent { .. } => {
            panic!("a client scope")
        }
    }
}

fn empty_definitions() -> AppDefinitions {
    AppDefinitions {
        retention_classes: Vec::new(),
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: Vec::new(),
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 8_388_608,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 1,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    }
}

fn config_data(sends_and_starts: SendsAndStarts) -> ClientConfigData {
    ClientConfigData {
        database: crate::client::DatabaseSettings::with_defaults(
            crate::manifest::core_database_url("postgresql://u@h/d"),
        ),
        app_databases: AppDatabasesManifest::try_from(BTreeMap::new())
            .expect("no app database is a valid set"),
        worker: WorkerChoice::NoWorker,
        scheduler: SchedulerChoice::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsPort::Off,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec: AppCodec::PlainValues,
        sends_and_starts,
    }
}

#[test]
fn checked_inputs_give_back_the_config_the_family_and_the_code() {
    let data = config_data(SendsAndStarts::TurnedOff);
    let connect = ConnectInputs::parse_config(data.database.clone(), PoolProfile::Producer)
        .expect("a plain URL parses");
    let config = ClientConfig::of_checked(data, connect);
    let code = AppCode::new(AppCodeParts {
        tasks: crate::core::TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows: WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    });
    let checked = CheckedClient::for_test(ClientFamily::Python, config, empty_definitions(), code);
    assert_eq!(checked.family(), ClientFamily::Python);
    assert_eq!(
        checked.config().sends_and_starts(),
        SendsAndStarts::TurnedOff
    );
    assert!(matches!(checked.config().worker(), WorkerChoice::NoWorker));
    assert_eq!(
        checked.config().connect().config().database_url,
        "postgresql://u@h/d"
    );
    assert!(checked.definitions().tasks.is_empty());
    assert!(!checked.code().tasks().contains("t.a"));
}
