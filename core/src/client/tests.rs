//! Tests of the client types: the defaults table against the v9 text, the
//! parse of the database settings, the connected scopes and the checked inputs.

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
use crate::check::CheckedClient;
use crate::client::SchedulerSettings;
use perennial_core_db::db::{PoolRole, PoolSizingError};
use perennial_core_durable::host::{AppCode, AppCodeParts, WorkflowCode};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::app_databases::AppDatabases;
use perennial_core_model::core::declarations::ClusterSettingsDeclaration;
use perennial_core_model::core::declarations::{AppCodec, AppDefinitions};
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::core::{PostgresConfig, PostgresConfigError};
use perennial_core_model::refusal::NameKind;
use perennial_core_model::refusal::RefusalKind;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{main_pool_plan, open_pools_for_test_url};
use perennial_core_store::broker::PoolProfile;

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const DAY: Duration = Duration::from_secs(86_400);

/// The defaults that the three v9 files state, one literal for each.
///
/// `Database`: `pool_size` 15; `acquire_timeout` 30 s; `recycle_after` 30 min;
/// `close_idle_after` 10 min;
/// `tcp_user_timeout` 30 s. `Cluster`: `stored_value_limit_bytes` 8,388,608;
/// `repeat_records` 1 day; `worker_snapshots` 7 days; `incident_records` 30
/// days; `batches_at_once` 4; `lock_entries_for_other_apps` 1,000.
/// `WorkflowPolicy`: `wake_up_time_limit` 60 s; `wake_up_time_slice` 10 s;
/// `linger` 2 s. `Worker`: `claim_lease` 60 s; `beat_interval` 30 s;
/// `self_stop_after` 120 s; `liveness_margin` 30 s; `shutdown_wait_limit` 300
/// s. `Scheduler`: `check_interval` 1 s. A workflow: `max_steps_per_segment`
/// 1,000.
#[test]
fn the_defaults_table_equals_the_defaults_that_the_specification_states() {
    let defaults = CLIENT_DEFAULTS;
    assert_eq!(
        defaults.database,
        DatabaseDefaults {
            pool_size: 15,
            acquire_timeout: 30 * SECOND,
            recycle_after: 30 * MINUTE,
            close_idle_after: 10 * MINUTE,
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
        config.pool_timeout.as_duration(),
        CLIENT_DEFAULTS.database.acquire_timeout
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
    config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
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

/// The pool of a client never opens more connections than the program says:
/// the operator of a shared database counts on the number.
#[test]
fn the_pool_size_of_a_client_is_the_most_connections_of_its_pool() {
    for pool_size in [1, 5, CLIENT_DEFAULTS.database.pool_size] {
        let settings = DatabaseSettings {
            pool_size,
            ..default_database_settings()
        };
        let inputs = ConnectInputs::parse(&settings, PoolProfile::Producer)
            .expect("the settings are accepted");
        let plan =
            main_pool_plan(inputs.config(), PoolProfile::Producer).expect("the pool has a size");
        assert_eq!(plan.sizing.size(), pool_size, "pool_size {pool_size}");
    }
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
fn a_wake_up_child_scope_has_no_listener_and_its_pools_open() {
    let connected = Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/perennial_p4_c0_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    );
    assert!(matches!(connected.listener(), ListenerAccess::NoListener));
    assert!(connected.open_pools().is_ok());
    assert_eq!(connected.statement_log(), StatementLog::Off);
    assert!(!connected.calls().is_cancelled());
}

#[tokio::test]
async fn a_client_scope_has_its_listener_its_pools_and_its_token() {
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let connected = Connected::for_test_url(&url).await;
    assert!(matches!(connected.listener(), ListenerAccess::Listener(_)));
    assert!(connected.open_pools().is_ok());
    assert!(matches!(connected.scope(), ConnectedScope::Client(_)));
    connected.calls().cancel();
    assert!(connected.calls().is_cancelled());
    match connected.scope() {
        ConnectedScope::Client(connection) => {
            let _closed = connection.core().close().await;
        }
        ConnectedScope::WakeUpChild { .. }
        | ConnectedScope::WorkerParent { .. }
        | ConnectedScope::Detached => panic!("a client scope"),
    }
}

fn empty_definitions() -> AppDefinitions {
    AppDefinitions {
        queues: Vec::new(),
        retention_classes: Vec::new(),
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: Vec::new(),
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    8_388_608,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 1,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

fn config_data(sends_and_starts: SendsAndStarts) -> ClientConfigData {
    ClientConfigData {
        database: crate::client::DatabaseSettings::with_defaults(
            perennial_core_model::manifest::core_database_url("postgresql://u@h/d"),
        ),
        app_databases: BTreeMap::new(),
        worker: WorkerChoice::NoWorker,
        scheduler: SchedulerSettings::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec: AppCodec::PlainValues,
        sends_and_starts,
        process_exit: perennial_core_model::process_exit::ProcessExit::default(),
        give_up_after: crate::client::GiveUpAfter::default(),
        sites: crate::client::ConfigSites::not_captured(),
    }
}

#[test]
fn checked_inputs_give_back_the_config_the_family_and_the_code() {
    let data = config_data(SendsAndStarts::TurnedOff);
    let connect =
        ConnectInputs::parse(&data.database, PoolProfile::Producer).expect("a plain URL parses");
    let config = ClientConfig::of_checked(
        data,
        connect,
        AppDatabases::none().manifest(),
        CheckedWorker::NoWorker,
    );
    let code = AppCode::new(AppCodeParts {
        tasks: perennial_core_model::core::TaskRegistry::new(),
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
    assert!(matches!(checked.config().worker(), CheckedWorker::NoWorker));
    assert_eq!(
        checked.config().connect().config().database_url,
        "postgresql://u@h/d"
    );
    assert!(checked.definitions().tasks.is_empty());
    assert!(!checked.code().tasks().contains("t.a"));
}

/// A client whose database is on a port that no server listens on: a call
/// that is refused before its connect never meets that.
fn unconnected_client() -> ClientCore {
    ClientCore::create(crate::client::client_core::tests::checked_on(
        crate::client::client_core::tests::small_config("postgresql://u@127.0.0.1:1/none"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ))
}

/// The typed request of a send of `t.echo` with `priority`.
fn echo_send(
    priority: i64,
) -> perennial_core_operations::operations::wire::families::sends::requests::SendTaskRequest {
    use perennial_core_model::wire::scalars::{Int, SmallInt, UserJson};
    use perennial_core_operations::operations::wire::families::sends::requests::{
        SendTaskRequest, TaskItem, TaskTarget,
    };
    use perennial_core_operations::operations::wire::families::sends::values::{
        DueWire, RetentionWire, TaskSendDue,
    };
    SendTaskRequest {
        task: TaskTarget {
            name: perennial_core_model::refusal::RegisteredName::new("t.echo".to_owned())
                .expect("a short name"),
        },
        trace: None,
        item: TaskItem {
            input: UserJson(b"{}".to_vec().into()),
            priority: Some(Int(priority)),
            queue: None,
            retention: Some(RetentionWire::Days(SmallInt(14))),
            due: DueWire(TaskSendDue::Immediate),
            deadline: None,
            key: None,
            run_limit: None,
            sent_at: None,
            run: None,
        },
    }
}

/// A typed request passes the reader of the wire in `ClientCore::run_request`:
/// a value outside its v9 bound is the `InvalidCall` of a wire call, with its
/// argument, before any connect.
#[tokio::test]
async fn a_typed_send_with_a_priority_outside_its_bound_is_refused_before_any_connect() {
    use perennial_core_operations::operations::sends::task_send::SendTask;
    let client = unconnected_client();
    let refused = client
        .run_request::<SendTask>(echo_send(500), CallForm::Async, CallGiveUp::AppDefault)
        .await
        .expect_err("the priority is outside 1..=100");
    assert_eq!(
        refused.kind,
        RefusalKind::InvalidCall {
            code: perennial_core_model::catalog::InvalidCallCode::CountOutOfRange,
            field: perennial_core_model::refusal::CallField::Priority,
        }
    );
    assert_eq!(client.close().await, CloseOutcome::NeverConnected);
}

/// `ClientCore::build_caller` reads its typed request back as
/// `ClientCore::run_request` does.
#[tokio::test]
async fn a_typed_caller_send_with_a_priority_outside_its_bound_is_refused_before_any_connect() {
    use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
    use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    let client = unconnected_client();
    let request = InCaller {
        database: CallerDatabaseWire::Engine,
        call: echo_send(500),
    };
    let refused = client
        .build_caller::<SendTaskInCaller>(request, CallForm::Async)
        .await
        .expect_err("the priority is outside 1..=100");
    assert!(
        matches!(
            refused.kind,
            RefusalKind::InvalidCall {
                code: perennial_core_model::catalog::InvalidCallCode::CountOutOfRange,
                ..
            }
        ),
        "{:?}",
        refused.kind
    );
    assert_eq!(client.close().await, CloseOutcome::NeverConnected);
}

/// The target of a typed request's boundary refusal is the target of the
/// request, on the app path and in the caller's transaction.
#[tokio::test]
async fn a_typed_build_refusal_names_its_subject_target() {
    use perennial_core_model::refusal::SubjectTarget;
    use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
    use perennial_core_operations::operations::sends::task_send::SendTask;
    use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    let client = unconnected_client();
    let expected = SubjectTarget::named(
        NameKind::Task,
        &perennial_core_model::refusal::RegisteredName::new("t.echo".to_owned())
            .expect("a short name"),
    );
    let app_refused = client
        .run_request::<SendTask>(echo_send(500), CallForm::Async, CallGiveUp::AppDefault)
        .await
        .expect_err("the priority is outside 1..=100");
    assert!(matches!(app_refused.kind, RefusalKind::InvalidCall { .. }));
    assert_eq!(app_refused.subject.target, expected);
    let caller_refused = client
        .build_caller::<SendTaskInCaller>(
            InCaller {
                database: CallerDatabaseWire::Engine,
                call: echo_send(500),
            },
            CallForm::Async,
        )
        .await
        .expect_err("the priority is outside 1..=100");
    assert!(matches!(
        caller_refused.kind,
        RefusalKind::InvalidCall { .. }
    ));
    assert_eq!(caller_refused.subject.target, expected);
    assert_eq!(client.close().await, CloseOutcome::NeverConnected);
}

/// A refusal of `build_caller` inside `run_caller_request` leaves the caller's
/// transaction able only to roll back, with one abort statement.
#[tokio::test]
async fn a_typed_caller_request_that_fails_to_build_runs_the_abort_statement_once() {
    use crate::client::client_core::tests::RecordsStatements;
    use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
    use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    let client = unconnected_client();
    let request = InCaller {
        database: CallerDatabaseWire::Engine,
        call: echo_send(500),
    };
    let mut caller = RecordsStatements::default();
    let refused = client
        .run_caller_request::<SendTaskInCaller, _>(request, &mut caller, CallForm::Async)
        .await
        .expect_err("the priority is outside 1..=100");
    assert!(
        matches!(refused.kind, RefusalKind::InvalidCall { .. }),
        "{:?}",
        refused.kind
    );
    assert_eq!(caller.ran, vec!["caller_transaction_abort"]);
}

/// The database settings of v9 `Database(url)` with no other value.
fn default_database_settings() -> DatabaseSettings {
    DatabaseSettings::with_defaults(perennial_core_model::manifest::core_database_url(
        "postgresql://u@h/d",
    ))
}

#[test]
fn log_statements_sets_the_statement_log_of_the_config() {
    let off = ConnectInputs::parse(&default_database_settings(), PoolProfile::Producer)
        .expect("the settings parse");
    assert!(!off.config().echo);
    let settings = DatabaseSettings {
        log_statements: true,
        ..default_database_settings()
    };
    let on = ConnectInputs::parse(&settings, PoolProfile::Producer).expect("the settings parse");
    assert!(on.config().echo);
}

#[test]
fn the_default_database_settings_give_the_pool_config_of_their_values() {
    let settings = DatabaseSettings {
        session: SessionConnection::PoolerSessionUrl(
            perennial_core_model::manifest::core_database_url("postgresql://u@h:6432/d"),
        ),
        pool_size: 7,
        acquire_timeout: Duration::from_secs(12),
        recycle_after: Duration::from_secs(600),
        tcp_user_timeout: Duration::from_millis(15_000),
        ..default_database_settings()
    };
    let inputs =
        ConnectInputs::parse(&settings, PoolProfile::Producer).expect("the settings parse");
    let config = inputs.config();
    assert_eq!(config.pool_size, 7);
    assert_eq!(
        config.pool_timeout,
        perennial_core_model::manifest::WholeMicroseconds::from_secs(12)
    );
    assert_eq!(
        config.pool_recycle,
        perennial_core_model::manifest::PoolRecycle::after_seconds(600)
    );
    assert_eq!(
        config.tcp_user_timeout,
        perennial_core_model::core::config::socket::input::TcpUserTimeoutConfig::After {
            microseconds: 15_000_000
        }
    );
    assert_eq!(
        config.session_database,
        perennial_core_model::core::SessionDatabase::Separate {
            url: "postgresql://u@h:6432/d".to_owned()
        }
    );
    assert_eq!(inputs.profile(), PoolProfile::Producer);
}

#[test]
fn database_durations_with_a_part_below_one_millisecond_keep_their_microseconds_end_to_end() {
    let settings = DatabaseSettings {
        acquire_timeout: Duration::from_micros(500),
        recycle_after: Duration::from_micros(1_500),
        close_idle_after: perennial_core_model::core::config::idle_close::IdleClose::After(
            Duration::from_micros(2_500),
        ),
        tcp_user_timeout: Duration::from_micros(250),
        ..default_database_settings()
    };
    let inputs = ConnectInputs::parse(&settings, PoolProfile::Producer).expect("500 us is valid");
    let config = inputs.config();
    assert_eq!(
        config.pool_timeout.as_duration(),
        Duration::from_micros(500)
    );
    assert_eq!(
        config.pool_recycle,
        perennial_core_model::manifest::PoolRecycle::after_micros(1_500)
    );
    assert_eq!(
        config.pool_idle_close,
        perennial_core_model::manifest::PoolIdleClose::after_micros(2_500)
    );
    assert_eq!(
        config.tcp_user_timeout,
        perennial_core_model::core::config::socket::input::TcpUserTimeoutConfig::After {
            microseconds: 250
        }
    );
    let plan = perennial_core_store::broker::pools::main_pool_plan(config, PoolProfile::Producer)
        .expect("pool plan builds");
    assert_eq!(plan.checkout_wait, Duration::from_micros(500));
    assert_eq!(
        plan.max_age,
        perennial_core_db::db::ConnectionAge::ReplaceAfter(Duration::from_micros(1_500))
    );
}

#[test]
fn a_database_length_with_a_part_below_one_microsecond_is_refused_with_its_field() {
    let settings = DatabaseSettings {
        acquire_timeout: Duration::from_nanos(500),
        ..default_database_settings()
    };
    let refused = ConnectInputs::parse(&settings, PoolProfile::Producer)
        .expect_err("a fraction of a microsecond is refused");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Duration {
            field: DatabaseDurationField::AcquireTimeout,
            cause: DurationSettingRefused::NotWholeUnits,
        }
    ));
}

#[test]
fn a_wait_of_zero_for_a_connection_is_refused_with_its_field() {
    let settings = DatabaseSettings {
        acquire_timeout: Duration::ZERO,
        ..default_database_settings()
    };
    let refused = ConnectInputs::parse(&settings, PoolProfile::Producer)
        .expect_err("no call could get a connection");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Duration {
            field: DatabaseDurationField::AcquireTimeout,
            cause: DurationSettingRefused::NotAboveZero,
        }
    ));
}

#[test]
fn a_database_length_above_64_bits_of_microseconds_is_refused_with_its_field() {
    let settings = DatabaseSettings {
        tcp_user_timeout: Duration::from_secs(u64::MAX),
        ..default_database_settings()
    };
    let refused = ConnectInputs::parse(&settings, PoolProfile::Producer)
        .expect_err("the microseconds do not fit 64 bits");
    assert!(matches!(
        refused,
        ConnectInputsRefused::Duration {
            field: DatabaseDurationField::TcpUserTimeout,
            cause: DurationSettingRefused::AboveMaximum { maximum },
        } if maximum == u64::MAX
    ));
}
