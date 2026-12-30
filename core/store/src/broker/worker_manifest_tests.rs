//! The worker manifest that the settings of a client give.

use crate::broker::connect_inputs::ConnectInputs;
use crate::broker::pools::PoolProfile;
use perennial_core_model::client_settings::app_settings::{
    DatabaseSettings, LogFormat, OtlpEndpoint, OtlpEndpointText, TelemetrySettings,
};
use perennial_core_model::client_settings::worker_settings::{
    ChildLaunchSettings, ChildProcessStartSettings, DatabaseStepConnectionsSetting,
    IsolatedProcessesSettings, PreloadSettings, RecycleAboveMemory, RecycleAfterCount,
    RecycleSettings, SchedulerSettings, SharedProcessSettings, SharedProcessesSettings,
    WorkerSettings, WorkflowPolicySettings,
};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::app_databases::AppDatabasesManifest;
use perennial_core_model::core::config::bounded::{BoundedU32, BoundedU64};
use perennial_core_model::core::config::child_sizing::shared_async_database_step_connections;
use perennial_core_model::core::config::worker_profile::{
    ParentCpu, ProfileRequest, MAX_MEMORY_LIMIT_BYTES,
};
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, QueueDeclaration,
};
use perennial_core_model::core::listen_address::ListenAddress;
use perennial_core_model::manifest::core_database_url;
use perennial_core_model::worker_manifest::sections::WakeUpCrashLimit;
use perennial_core_model::worker_manifest::settings::{
    derived_pool_of, micros, step_connections_of, DatabaseStepModes, DatabaseStepUse,
    ProcessSettingField, WorkerManifestParts, WorkerSettingCause, WorkerSettingField,
    WorkerSettingRefused,
};
use perennial_core_model::worker_manifest::{
    ChildPoolConnections, ChildPoolMinSize, ChildProgram, ChildStartHookManifest,
    ChildStartHookMicros, ClaimLease, ClusterWideCap, Isolated, IsolatedPoolManifest,
    IsolatedRecycleManifest, LimitBytes, LimitTasks, MemoryLimit, MetricsEndpoint, Microseconds,
    Queues, SchedulerChoice, SharedAsync, SharedRecycleManifest, SharedThread, TaskLimit,
    WakeUpCrashLimitChoice, WorkerEndedSpans, WorkerLogLevel, WorkerManifest,
};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::time::Duration;

/// The settings of a worker of two isolated child processes, one shared
/// async child process of 20 seats and a workflow policy, that starts its
/// child processes as the host program. It serves the queues of
/// [`queues`].
fn settings() -> WorkerSettings {
    let launch = ChildLaunchSettings {
        command: ChildCommand {
            program: "/srv/app/worker".into(),
            args: vec![OsString::from("--child")],
        },
        program: ChildProgram::Host,
        preload: PreloadSettings::NoPreload,
        log_level: WorkerLogLevel::Info,
    };
    WorkerSettings {
        isolated: IsolatedProcessesSettings::Processes {
            count: 2,
            recycle: RecycleSettings {
                after_count: RecycleAfterCount::Attempts(50),
                above_memory: RecycleAboveMemory::Bytes(512 * 1_048_576 + 1),
            },
        },
        shared_async: SharedProcessesSettings::Processes(SharedProcessSettings {
            recycle: RecycleSettings {
                after_count: RecycleAfterCount::Attempts(30),
                above_memory: RecycleAboveMemory::NoLimit,
            },
            ..SharedProcessSettings::of_spec(1, 20, Duration::from_secs(15))
        }),
        workflows: WorkflowPolicySettings::with_defaults(5),
        child_process_start: ChildProcessStartSettings::Within(Duration::from_secs(2)),
        beat_interval: Duration::from_secs(20),
        ..WorkerSettings::with_defaults("batch".to_owned(), launch)
    }
}

/// The queues of the definitions: `high` (priority 1, cap 3) and `low`
/// (priority 100, no cap).
fn queues() -> Vec<QueueDeclaration> {
    vec![
        QueueDeclaration {
            name: "high".to_owned(),
            priority: 1,
            permit_limit: Some(3),
            stripe_count: None,
        },
        QueueDeclaration {
            name: "low".to_owned(),
            priority: 100,
            permit_limit: None,
            stripe_count: None,
        },
    ]
}

/// The cluster settings of the definitions, with a cap of 20.
fn cluster() -> ClusterSettingsDeclaration {
    ClusterSettingsDeclaration {
        stored_value_limit:
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                8_388_608,
            ),
        cluster_cap: Some(ClusterCapDeclaration {
            limit: 20,
            stripes: None,
        }),
        worker_snapshot_days: 7,
        incident_record_days: 30,
        request_record_days: 1,
        batches_at_once: 4,
        lock_entries_for_other_apps: 1_000,
        suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
    }
}

/// The manifest of `worker` with the default database settings, the
/// metrics port 9100 and a trace endpoint.
fn built(worker: &WorkerSettings) -> Result<WorkerManifest, WorkerSettingRefused> {
    built_with_scheduler(worker, &SchedulerSettings::NoScheduler)
}

/// [`built`] with `scheduler`.
fn built_with_scheduler(
    worker: &WorkerSettings,
    scheduler: &SchedulerSettings,
) -> Result<WorkerManifest, WorkerSettingRefused> {
    built_with_trace_endpoint(
        worker,
        scheduler,
        OtlpEndpoint::Endpoint(
            OtlpEndpointText::new("http://collector:4317".to_owned()).expect("an endpoint"),
        ),
    )
}

/// No workflow version runs a database step.
const NO_DATABASE_STEPS: DatabaseStepModes = DatabaseStepModes {
    shared_async: DatabaseStepUse::RunsNone,
    shared_thread: DatabaseStepUse::RunsNone,
    database_pool_size: 5,
};

/// [`built`] with `scheduler` and the trace export `otlp_trace`.
fn built_with_trace_endpoint(
    worker: &WorkerSettings,
    scheduler: &SchedulerSettings,
    otlp_trace: OtlpEndpoint,
) -> Result<WorkerManifest, WorkerSettingRefused> {
    let database = DatabaseSettings::with_defaults(core_database_url("postgresql://u@h/d"));
    let connect =
        ConnectInputs::parse(&database, PoolProfile::Producer).expect("the settings parse");
    let telemetry = TelemetrySettings {
        logs: LogFormat::Text,
        metrics: MetricsEndpoint::of_address(
            ListenAddress::parse("0.0.0.0:9100").expect("a listen address"),
        ),
        otlp_trace,
    };
    WorkerManifest::of_settings(&WorkerManifestParts {
        database_steps: NO_DATABASE_STEPS,
        worker,
        queues: &queues(),
        database: &database,
        connect: connect.config(),
        app_databases: &AppDatabasesManifest::try_from(BTreeMap::new()).expect("an empty set"),
        scheduler,
        telemetry: &telemetry,
        cluster: &cluster(),
    })
}

#[test]
fn the_worker_settings_give_the_profile_of_their_values() {
    let manifest = built(&settings()).expect("the settings have a manifest");
    assert_eq!(
        manifest.profile,
        ProfileRequest::Named {
            name: "batch".to_owned()
        }
    );
    let profile = &manifest.profiles["batch"];
    let Isolated::Children { count, recycle, .. } = profile.isolated else {
        panic!(
            "the profile has isolated child processes: {:?}",
            profile.isolated
        );
    };
    assert_eq!(count.0.get(), 2);
    assert_eq!(
        recycle.after,
        TaskLimit::Tasks {
            tasks: LimitTasks(bounded_count(50))
        }
    );
    // 512 MiB and one byte stay exact bytes (no rounding up to MiB).
    assert_eq!(
        recycle.above,
        MemoryLimit::Bytes {
            bytes: LimitBytes(bounded_u64(512 * 1_048_576 + 1))
        }
    );
    let SharedAsync::Children {
        seats,
        recycle,
        max_drain_time_micros,
        ..
    } = profile.shared_async
    else {
        panic!("the profile has shared async child processes");
    };
    assert_eq!(seats.0.get(), 20);
    // 30 attempts per child process (not divided by 20 seats).
    assert_eq!(
        recycle.after,
        TaskLimit::Tasks {
            tasks: LimitTasks(bounded_count(30))
        }
    );
    assert_eq!(max_drain_time_micros.get(), 15_000_000);
    assert_eq!(profile.drain_timeout_micros.get(), 300_000_000);
    assert!(manifest.selected_profile().is_ok());
}

#[test]
fn the_worker_settings_give_the_sections_of_their_values() {
    let manifest = built(&settings()).expect("the settings have a manifest");
    assert_eq!(manifest.recovery.beat_interval_micros.0.get(), 20_000_000);
    assert_eq!(
        manifest.recovery.shutdown_wait_limit_micros.0.get(),
        300_000_000
    );
    assert_eq!(
        manifest.recovery.wake_up_crash_limit,
        WakeUpCrashLimitChoice::Limit {
            limit: WakeUpCrashLimit(bounded_count(5))
        }
    );
    assert_eq!(
        manifest.claim.claim_lease,
        ClaimLease::Microseconds {
            micros: Microseconds(bounded_u64(60_000_000))
        }
    );
    assert_eq!(
        manifest.claim.cluster_wide_cap,
        ClusterWideCap::Tasks {
            tasks: LimitTasks(bounded_count(20))
        }
    );
    let Queues::Custom { queues } = &manifest.claim.queues else {
        panic!("the worker serves its queues");
    };
    let names: Vec<&str> = queues.iter().map(|queue| queue.name.as_str()).collect();
    assert_eq!(names, ["high", "low"]);
    assert_eq!(
        manifest.worker_ended_spans,
        WorkerEndedSpans::MakeSpans {
            endpoint: OtlpEndpointText::new("http://collector:4317".to_owned())
                .expect("an endpoint"),
        }
    );
    assert_eq!(
        manifest.metrics_endpoint,
        MetricsEndpoint::of_address(
            ListenAddress::parse("0.0.0.0:9100").expect("a listen address")
        )
    );
    assert_eq!(manifest.child_launch.command.args, ["--child"]);
    assert_eq!(
        manifest.child_launch.start_hook,
        ChildStartHookManifest::StartHook {
            max_duration_micros: ChildStartHookMicros::try_from(2_000_000)
                .expect("a limit above 0")
        }
    );
}

/// A count inside the bound of its field.
fn bounded_count<const MIN: u32, const MAX: u32>(value: u32) -> BoundedU32<MIN, MAX> {
    BoundedU32::try_from(value).expect("the test count is inside its bound")
}

/// A 64-bit count inside the bound of its field.
fn bounded_u64<const MIN: u64, const MAX: u64>(value: u64) -> BoundedU64<MIN, MAX> {
    BoundedU64::try_from(value).expect("the test count is inside its bound")
}

#[test]
fn a_worker_setting_outside_its_bound_is_refused_with_its_field_path() {
    let mut worker = settings();
    worker.isolated = IsolatedProcessesSettings::Processes {
        count: 0,
        recycle: RecycleSettings::NO_RECYCLE,
    };
    let refused = built(&worker).expect_err("no isolated child process count of 0");
    assert_eq!(
        refused,
        WorkerSettingRefused {
            field: WorkerSettingField::Isolated(ProcessSettingField::Count),
            cause: WorkerSettingCause::OutsideBound {
                minimum: 1,
                maximum: 1_024
            },
        }
    );
    assert_eq!(
        refused.to_string(),
        "the worker setting `isolated.count` is refused: it is outside 1..=1024"
    );
}

#[test]
fn a_length_with_a_part_below_a_microsecond_is_refused() {
    let mut worker = settings();
    worker.beat_interval = Duration::from_nanos(20_000_000_500);
    assert_eq!(
        built(&worker).expect_err("no part below a microsecond"),
        WorkerSettingRefused {
            field: WorkerSettingField::BeatInterval,
            cause: WorkerSettingCause::NotWholeMicroseconds,
        }
    );
}

/// A length with a part below one millisecond is a valid length: the
/// manifest keeps every microsecond.
#[test]
fn a_length_with_a_part_below_a_millisecond_keeps_its_microseconds() {
    let mut worker = settings();
    worker.beat_interval = Duration::from_micros(20_000_500);
    let manifest = built(&worker).expect("a part below a millisecond is valid");
    assert_eq!(manifest.recovery.beat_interval_micros.0.get(), 20_000_500);
}

#[test]
fn a_memory_limit_of_zero_bytes_is_refused_with_its_bound_in_bytes() {
    let mut worker = settings();
    worker.isolated = IsolatedProcessesSettings::Processes {
        count: 1,
        recycle: RecycleSettings {
            after_count: RecycleAfterCount::NoLimit,
            above_memory: RecycleAboveMemory::Bytes(0),
        },
    };
    assert_eq!(
        built(&worker).expect_err("no memory limit of 0 bytes"),
        WorkerSettingRefused {
            field: WorkerSettingField::Isolated(ProcessSettingField::RecycleAboveMemoryBytes),
            cause: WorkerSettingCause::OutsideBound {
                minimum: 1,
                maximum: MAX_MEMORY_LIMIT_BYTES,
            },
        }
    );
}

#[test]
fn a_child_command_that_is_not_utf8_is_refused() {
    let mut worker = settings();
    worker.launch.command.program = OsString::from_vec(vec![0xff, 0xfe]).into();
    assert_eq!(
        built(&worker).expect_err("no program path that is not UTF-8"),
        WorkerSettingRefused {
            field: WorkerSettingField::LaunchCommand,
            cause: WorkerSettingCause::NotUtf8,
        }
    );
}

#[test]
fn the_parent_cpu_setting_goes_to_the_profile() {
    let own_core = WorkerSettings {
        parent_cpu: ParentCpu::OwnCore,
        ..settings()
    };
    let manifest = built(&own_core).expect("the settings have a manifest");
    assert_eq!(manifest.profiles["batch"].parent_cpu, ParentCpu::OwnCore);
    let shared = built(&settings()).expect("the settings have a manifest");
    assert_eq!(shared.profiles["batch"].parent_cpu, ParentCpu::Shared);
}

#[test]
fn the_scheduler_check_interval_is_whole_seconds_from_one_to_sixty() {
    let at = |length: Duration| {
        built_with_scheduler(
            &settings(),
            &SchedulerSettings::RunScheduler {
                check_interval: length,
            },
        )
    };
    for seconds in [1, 60] {
        let manifest = at(Duration::from_secs(seconds)).expect("a check interval in range");
        let SchedulerChoice::RunScheduler {
            check_interval_seconds,
        } = manifest.scheduler
        else {
            panic!("the settings run the scheduler");
        };
        assert_eq!(u64::from(check_interval_seconds.0.get()), seconds);
    }
    let field = WorkerSettingField::SchedulerCheckInterval;
    let refused = at(Duration::from_secs(61)).expect_err("above 60 seconds");
    assert_eq!(refused.field, field);
    assert_eq!(
        refused.cause,
        WorkerSettingCause::OutsideBound {
            minimum: 1,
            maximum: 60
        }
    );
    // A length of zero is not above zero: its own cause, not a bound.
    let refused = at(Duration::ZERO).expect_err("a zero interval");
    assert_eq!(refused.field, field);
    assert_eq!(refused.cause, WorkerSettingCause::NotAboveZero);
    let refused = at(Duration::from_millis(1_500)).expect_err("a part below a second");
    assert_eq!(refused.field, field);
    assert_eq!(refused.cause, WorkerSettingCause::NotWholeSeconds);
    let none = built(&settings()).expect("no scheduler");
    assert_eq!(none.scheduler, SchedulerChoice::NoScheduler);
}

#[test]
fn the_shutdown_wait_limit_is_the_drain_time_that_a_stop_waits() {
    let worker = WorkerSettings {
        shutdown_wait_limit: Duration::from_secs(45),
        ..settings()
    };
    let manifest = built(&worker).expect("the settings have a manifest");
    assert_eq!(
        manifest.profiles["batch"].drain_timeout_micros.get(),
        45_000_000
    );
    assert_eq!(
        manifest.recovery.shutdown_wait_limit_micros.0.get(),
        45_000_000
    );
}

#[test]
fn the_worker_manifest_keeps_subsecond_database_durations() {
    let worker = settings();
    let database = DatabaseSettings {
        acquire_timeout: Duration::from_millis(500),
        recycle_after: Duration::from_millis(1_500),
        ..DatabaseSettings::with_defaults(core_database_url("postgresql://u@h/d"))
    };
    let connect = ConnectInputs::parse(&database, PoolProfile::Worker).expect("valid database");
    let manifest = WorkerManifest::of_settings(&WorkerManifestParts {
        database_steps: NO_DATABASE_STEPS,
        worker: &worker,
        queues: &queues(),
        database: &database,
        connect: connect.config(),
        app_databases: &AppDatabasesManifest::try_from(BTreeMap::new()).expect("an empty set"),
        scheduler: &SchedulerSettings::NoScheduler,
        telemetry: &TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: OtlpEndpoint::Off,
        },
        cluster: &cluster(),
    })
    .expect("sub-second database durations build a worker manifest");
    assert_eq!(manifest.database.pool_timeout_micros.get(), 500_000);
    assert_eq!(
        manifest.database.pool_recycle,
        perennial_core_model::manifest::PoolRecycle::after_micros(1_500_000)
    );
    let selected = manifest.selected_profile().expect("profile selects");
    let broker_config = manifest.app_broker_config(&selected);
    assert_eq!(
        broker_config.pool_timeout.as_duration(),
        Duration::from_millis(500)
    );
    assert_eq!(
        broker_config.pool_recycle,
        perennial_core_model::manifest::PoolRecycle::after_micros(1_500_000)
    );
}

/// With no setting, a shared child process whose workflow versions run database
/// steps gets connections of their own for them, by its seats, so open steps never
/// take a connection from the writes of the wake-ups. A mode
/// with no database step gets none, and a setting is taken as it is.
#[test]
fn the_step_connections_follow_the_definitions_unless_the_setting_names_them() {
    let steps = DatabaseStepUse::RunsDatabaseSteps;
    let from_definitions = DatabaseStepConnectionsSetting::FromDefinitions;
    let pool = derived_pool_of(20, shared_async_database_step_connections);
    assert!(pool >= 1);
    assert_eq!(step_connections_of(from_definitions, steps, pool), pool);
    assert_eq!(
        step_connections_of(from_definitions, DatabaseStepUse::RunsNone, pool),
        0
    );
    for named in [0, 7] {
        let setting = DatabaseStepConnectionsSetting::PerProcess(named);
        assert_eq!(step_connections_of(setting, steps, pool), named);
    }
    assert_eq!(
        derived_pool_of(0, shared_async_database_step_connections),
        0
    );
}

#[test]
fn a_process_class_with_no_recycle_setting_has_no_recycle_in_the_manifest() {
    let shared = || {
        SharedProcessesSettings::Processes(SharedProcessSettings {
            recycle: RecycleSettings::NO_RECYCLE,
            ..SharedProcessSettings::of_spec(1, 20, Duration::from_secs(15))
        })
    };
    let mut worker = settings();
    worker.isolated = IsolatedProcessesSettings::Processes {
        count: 1,
        recycle: RecycleSettings::NO_RECYCLE,
    };
    worker.shared_async = shared();
    worker.shared_thread = shared();
    let manifest = built(&worker).expect("the settings have a manifest");
    let profile = &manifest.profiles["batch"];
    let Isolated::Children { recycle, .. } = profile.isolated else {
        panic!("the profile has isolated children: {:?}", profile.isolated);
    };
    assert_eq!(
        recycle,
        IsolatedRecycleManifest {
            after: TaskLimit::NoLimit,
            above: MemoryLimit::NoLimit,
        }
    );
    let SharedAsync::Children { recycle, .. } = profile.shared_async else {
        panic!("the profile has shared async children");
    };
    assert_eq!(
        recycle,
        SharedRecycleManifest {
            after: TaskLimit::NoLimit,
            above: MemoryLimit::NoLimit,
        }
    );
    let SharedThread::Children { recycle, .. } = profile.shared_thread else {
        panic!("the profile has shared thread children");
    };
    assert_eq!(
        recycle,
        SharedRecycleManifest {
            after: TaskLimit::NoLimit,
            above: MemoryLimit::NoLimit,
        }
    );
}

#[test]
fn an_isolated_process_has_a_pool_that_opens_when_needed_and_is_not_checked() {
    let manifest = built(&settings()).expect("the settings have a manifest");
    let Isolated::Children { pool, .. } = manifest.profiles["batch"].isolated else {
        panic!("the profile has isolated children");
    };
    assert_eq!(
        pool,
        IsolatedPoolManifest {
            min_size: ChildPoolMinSize(bounded_count(0)),
            max_size: ChildPoolConnections(bounded_count(1)),
            pre_ping: false,
        }
    );
}

#[test]
fn the_worker_manifest_carries_the_trace_switch_as_its_worker_ended_spans() {
    let endpoint = OtlpEndpointText::new("http://collector:4317".to_owned()).expect("an endpoint");
    let with = built_with_trace_endpoint(
        &settings(),
        &SchedulerSettings::NoScheduler,
        OtlpEndpoint::Endpoint(endpoint.clone()),
    )
    .expect("the settings have a manifest");
    assert_eq!(
        with.worker_ended_spans,
        WorkerEndedSpans::MakeSpans { endpoint }
    );
    let without = built_with_trace_endpoint(
        &settings(),
        &SchedulerSettings::NoScheduler,
        OtlpEndpoint::Off,
    )
    .expect("the settings have a manifest");
    assert_eq!(without.worker_ended_spans, WorkerEndedSpans::NoSpans);
}
