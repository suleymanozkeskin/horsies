use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use super::*;
use perennial_core_db::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
    CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
};
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::core::config::worker_profile::input;
use perennial_core_model::core::config::worker_profile::{
    IsolatedChildren, ParentPool, PoolSizeSetting, SharedAsyncChildren, SharedPool,
    SharedThreadChildren, MAX_CHILD_POOL_CONNECTIONS,
};
use perennial_core_store::test_support::migrated_pool;
use perennial_core_store::test_support::sql;

const THREAD_SEATS: u32 = 8;

fn bounded<const MIN: u32, const MAX: u32>(value: u32) -> BoundedU32<MIN, MAX> {
    BoundedU32::try_from(value).expect("test value inside bounds")
}

fn isolated(children: u32) -> IsolatedSetting {
    IsolatedSetting::IsolatedChildren(IsolatedChildren::new(bounded(children)))
}

fn shared_async(
    children: u32,
    seats: u32,
    max_size: PoolSizeSetting,
    database_step_connections: u32,
) -> SharedAsyncSetting {
    SharedAsyncSetting::SharedAsyncChildren(SharedAsyncChildren {
        pool: SharedPool {
            max_size,
            ..SharedPool::default()
        },
        database_step_connections: bounded(database_step_connections),
        ..SharedAsyncChildren::new(
            bounded(children),
            bounded(seats),
            std::num::NonZeroU64::new(15_000_000).expect("15 s"),
        )
    })
}

fn shared_thread(children: u32, seats: u32, database_step_connections: u32) -> SharedThreadSetting {
    SharedThreadSetting::SharedThreadChildren(SharedThreadChildren {
        database_step_connections: bounded(database_step_connections),
        ..SharedThreadChildren::new(
            bounded(children),
            bounded(seats),
            std::num::NonZeroU64::new(15_000_000).expect("15 s"),
        )
    })
}

fn set_pool_size(connections: u32) -> PoolSizeSetting {
    PoolSizeSetting::PoolSize {
        connections: bounded(connections),
    }
}

fn isolated_only(children: u32) -> WorkerProfile {
    WorkerProfile {
        isolated: isolated(children),
        ..WorkerProfile::default()
    }
}

fn direct() -> PostgresConfig {
    PostgresConfig::from_database_url("postgresql://postgres:none@127.0.0.1:1/none")
}

fn limit(max_connections: i32, superuser_reserved: i32, reserved: i32) -> ServerConnectionLimit {
    server_connection_limit(max_connections, superuser_reserved, reserved)
        .expect("limit without negative settings")
}

fn shared_async_pool_of(profile: &WorkerProfile) -> u32 {
    match &profile.shared_async {
        SharedAsyncSetting::SharedAsyncChildren(children) => {
            children.resolved_max_pool_size().get()
        }
        SharedAsyncSetting::NoSharedAsyncChildren {} => panic!("expected shared async children"),
    }
}

fn shared_thread_pool_of(profile: &WorkerProfile) -> u32 {
    match &profile.shared_thread {
        SharedThreadSetting::SharedThreadChildren(children) => {
            children.resolved_max_pool_size().get()
        }
        SharedThreadSetting::NoSharedThreadChildren {} => {
            panic!("expected shared thread children")
        }
    }
}

fn core_pool_for(url: &str, timeout: Duration) -> CorePool {
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("valid url")
        .with_connect_timeout(timeout);
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::WorkerProfile,
        sizing: PoolSizing::new(2, Reserve::NoReserve).expect("valid pool sizing"),
        checkout_wait: timeout,
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

fn unreachable_pool() -> CorePool {
    core_pool_for(
        "postgresql://postgres:none@127.0.0.1:1/none",
        Duration::from_millis(250),
    )
}

async fn usable_slots_of_test_server() -> u32 {
    let usable: i32 = sql::query_scalar(
        "SELECT current_setting('max_connections')::int
                - current_setting('superuser_reserved_connections')::int
                - COALESCE(current_setting('reserved_connections', true), '0')::int",
    )
    .fetch_one(&migrated_pool().await)
    .await
    .expect("read usable slots");
    u32::try_from(usable).expect("usable slots >= 0")
}

#[test]
fn formula_counts_listener_and_worker_beat_without_liveness_lock() {
    let profile = WorkerProfile {
        isolated: isolated(2),
        shared_async: shared_async(3, 10, PoolSizeSetting::PoolSizeFromSeats {}, 0),
        shared_thread: shared_thread(1, THREAD_SEATS, 0),
        ..WorkerProfile::default()
    };
    let parent = profile.resolved_parent_pool().get();
    let async_pool = shared_async_pool_of(&profile);
    let thread_pool = shared_thread_pool_of(&profile);
    let total =
        u64::from(parent) + 1 + 1 + 2 + 6 * u64::from(async_pool) + 2 * u64::from(thread_pool);

    let need = worker_connection_need(&profile, &direct());
    assert_eq!(need.listener, 1);
    assert_eq!(need.worker_beat, 1);
    assert_eq!(need.total(), total);
    assert_eq!(
        need.formula(),
        format!(
            "parent pool max_size {parent} + listener 1 + worker beat 1 \
             + 2 isolated children x isolated.pool max_size 1 \
             + 6 shared async children (3 serving + 3 draining) x shared_async.pool max_size {async_pool} \
             + 2 shared thread children (1 serving + 1 draining) x shared_thread.pool max_size {thread_pool} = {total}"
        )
    );
    assert!(!need.formula().contains("liveness lock"));
    assert!(!need.formula().contains("runner heartbeat"));
}

#[test]
fn database_step_connections_are_counted_per_shared_child() {
    let profile = WorkerProfile {
        isolated: isolated(1),
        shared_async: shared_async(2, 10, set_pool_size(4), 3),
        shared_thread: shared_thread(2, 4, 2),
        ..WorkerProfile::default()
    };
    let parent = profile.resolved_parent_pool().get();
    let thread_pool = shared_thread_pool_of(&profile);
    // parent + listener (1) + worker beat (1) + isolated (1*1)
    // + shared_async (4 children at the drain peak: 4*(4+3)=28)
    // + shared_thread (4 children at the drain peak: 4*(thread_pool+2))
    let expected = u64::from(parent) + 1 + 1 + 1 + 4 * (4 + 3) + 4 * (u64::from(thread_pool) + 2);

    let need = worker_connection_need(&profile, &direct());
    assert_eq!(need.total(), expected);
    assert!(
        need.formula()
            .contains("4 shared async children (2 serving + 2 draining) x (shared_async.pool max_size 4 + database_step_connections 3)"),
        "{}",
        need.formula()
    );
    assert!(
        need.formula().contains(&format!(
            "4 shared thread children (2 serving + 2 draining) x (shared_thread.pool max_size {thread_pool} + database_step_connections 2)"
        )),
        "{}",
        need.formula()
    );
}

/// A shared slot holds the child that it serves and a draining child beside
/// it, so the connection need counts two children per shared slot; an
/// isolated child has no drain overlap.
#[test]
fn a_shared_slot_counts_the_connections_of_its_draining_child() {
    let profile = WorkerProfile {
        isolated: isolated(2),
        shared_async: shared_async(3, 10, set_pool_size(4), 1),
        shared_thread: shared_thread(2, 4, 0),
        ..WorkerProfile::default()
    };
    let thread_pool = u64::from(shared_thread_pool_of(&profile));
    let need = worker_connection_need(&profile, &direct());
    let by_mode = |mode: ExecutionMode| {
        *need
            .child_pools
            .iter()
            .find(|pools| pools.mode == mode)
            .expect("the mode has children")
    };
    let isolated_pools = by_mode(ExecutionMode::Isolated);
    let async_pools = by_mode(ExecutionMode::SharedAsync);
    let thread_pools = by_mode(ExecutionMode::SharedThread);
    assert_eq!(
        (isolated_pools.peak_children(), isolated_pools.connections()),
        (2, 2)
    );
    assert_eq!(
        (async_pools.peak_children(), async_pools.connections()),
        (6, 6 * (4 + 1))
    );
    assert_eq!(
        (thread_pools.peak_children(), thread_pools.connections()),
        (4, 4 * thread_pool)
    );
    assert_eq!(async_pools.database_step_total(), 6);
    assert!(need
        .relay_places_note()
        .contains(&relay_places(need.parent_pool).to_string()));
    let wake_up_connections: u64 = wake_up_seat_sizing(&profile)
        .iter()
        .map(WakeUpSeatPoolSizing::connections)
        .sum();
    assert_eq!(
        wake_up_connections,
        need.total() - u64::from(need.parent_pool) - 2
    );
}

#[test]
fn separate_session_url_adds_session_pool_term() {
    let profile = isolated_only(1);
    let parent = profile.resolved_parent_pool().get();
    let mut separate = direct();
    separate.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
        url: "postgresql://postgres:none@127.0.0.1:1/none?application_name=session".to_owned(),
    };

    let need = worker_connection_need(&profile, &separate);
    assert_eq!(
        need.session_pool,
        SessionPoolTerm::Separate { max_size: parent }
    );
    assert_eq!(
        need.worker_beat, 2,
        "each beat also checks the session database"
    );
    assert_eq!(need.total(), 2 * u64::from(parent) + 4);
    assert_eq!(
        need.formula(),
        format!(
            "parent pool max_size {parent} + session pool max_size {parent} + listener 1 \
             + worker beat 2 + 1 isolated children x isolated.pool max_size 1 = {}",
            2 * u64::from(parent) + 4
        )
    );
}

#[test]
fn usable_slots_and_negative_setting_validation() {
    let server = limit(100, 3, 2);
    assert_eq!(server.max_connections(), 100);
    assert_eq!(server.reserved(), 5);
    assert_eq!(server.usable(), 95);
    assert_eq!(limit(5, 3, 4).usable(), 0);

    for (settings, named) in [
        ((-1, 3, 0), "max_connections"),
        ((100, -1, 0), "superuser_reserved_connections"),
        ((100, 3, -1), "reserved_connections"),
    ] {
        let (max_connections, superuser_reserved, reserved) = settings;
        match server_connection_limit(max_connections, superuser_reserved, reserved) {
            Err(ConnectionLimitUnreadable::NegativeSetting { setting, value }) => {
                assert_eq!(setting, named);
                assert_eq!(value, -1);
            }
            other => panic!("{named}: expected NegativeSetting, got {other:?}"),
        }
    }
}

#[test]
fn comparison_and_boot_connection_log_levels() {
    let profile = isolated_only(20);
    let total = worker_connection_need(&profile, &direct()).total();
    let at_total = i32::try_from(total).expect("small total");

    let fits = compare_connections(&profile, &direct(), limit(at_total, 0, 0));
    assert!(matches!(fits, ConnectionFit::Fits { .. }));
    let fits_log = boot_connection_log("default", &BootConnectionFit::Compared(fits));
    assert_eq!(fits_log.level, BootLogLevel::Info);

    let exceeds = compare_connections(&profile, &direct(), limit(at_total - 1, 0, 0));
    assert!(matches!(exceeds, ConnectionFit::ExceedsServer { .. }));
    let exceeds_log = boot_connection_log("default", &BootConnectionFit::Compared(exceeds));
    assert_eq!(exceeds_log.level, BootLogLevel::Warning);
    assert!(exceeds_log.message.contains("To fix:"));

    let profiles = BTreeMap::from([
        ("zeta".to_owned(), isolated_only(50)),
        ("alpha".to_owned(), isolated_only(60)),
    ]);
    let errors = worker_connection_errors(&profiles, &direct(), limit(20, 0, 0));
    assert_eq!(errors.len(), 2);
    assert!(errors[0].message.starts_with("worker_profiles['alpha']:"));
    assert!(errors[1].message.starts_with("worker_profiles['zeta']:"));
    assert_eq!(
        errors[0].code,
        Some(EngineErrorCode::CheckWorkerConnections)
    );
}

#[tokio::test]
async fn a_transaction_pooler_reads_no_connection_limit_at_boot() {
    let pool = unreachable_pool();
    let mut config = AppConfig::from_database_url(
        "postgresql://postgres:none@127.0.0.1:1/none",
        perennial_core_model::model_test_support::key_horizon::TEST_KEY_HORIZON,
    );
    config.database.session_database =
        perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://postgres:none@127.0.0.1:2/none".to_owned(),
        };
    let boot = boot_connection_fit_on(
        &isolated_only(1),
        WorkerWorkloadKind::TasksOnly,
        &config.database,
        &pool,
        StatementLog::Off,
    )
    .await;
    assert!(matches!(boot, BootConnectionFit::NotComparedThroughPooler));
}

#[test]
fn workload_sizing_gives_zero_child_db_conns_for_tasks_only_and_full_wake_up_pools_for_workflows() {
    let profile = WorkerProfile {
        isolated: isolated(2),
        shared_async: shared_async(2, 16, set_pool_size(8), 2),
        shared_thread: shared_thread(1, THREAD_SEATS, 1),
        ..WorkerProfile::default()
    };
    let broker = direct();

    let tasks_only =
        worker_connection_need_for_workload(&profile, &broker, WorkerWorkloadKind::TasksOnly);
    let with_workflows =
        worker_connection_need_for_workload(&profile, &broker, WorkerWorkloadKind::WithWorkflows);

    // TasksOnly: children open 0 DB connections (parent + listener + beat only).
    assert!(tasks_only.child_pools.iter().all(|m| m.connections() == 0));
    assert_eq!(
        tasks_only.total(),
        u64::from(tasks_only.parent_pool)
            + u64::from(LISTENER_CONNECTIONS_PER_WORKER)
            + u64::from(WORKER_BEAT_CONNECTIONS_PER_WORKER)
    );

    // WithWorkflows: wake-up children open their runtime pool + database_step_connections.
    let wake_up_sizing = wake_up_seat_sizing(&profile);
    assert!(!wake_up_sizing.is_empty());
    let wake_up_child_conns: u64 = wake_up_sizing
        .iter()
        .map(WakeUpSeatPoolSizing::connections)
        .sum();
    assert!(wake_up_child_conns > 0);
    assert_eq!(
        with_workflows.total(),
        tasks_only.total() + wake_up_child_conns
    );

    let fit_tasks = compare_connections_for_workload(
        &profile,
        &broker,
        WorkerWorkloadKind::TasksOnly,
        limit(i32::try_from(tasks_only.total()).unwrap(), 0, 0),
    );
    assert!(matches!(fit_tasks, ConnectionFit::Fits { .. }));

    let fit_workflows = compare_connections_for_workload(
        &profile,
        &broker,
        WorkerWorkloadKind::WithWorkflows,
        limit(i32::try_from(tasks_only.total()).unwrap(), 0, 0),
    );
    assert!(matches!(fit_workflows, ConnectionFit::ExceedsServer { .. }));
}

#[tokio::test]
async fn an_unreachable_server_makes_the_connection_limit_unreadable() {
    let read = read_connection_limit_on(&unreachable_pool(), StatementLog::Off).await;

    assert!(
        matches!(
            read,
            Err(ConnectionLimitUnreadable::Database(BrokerError::Statement(
                _
            )))
        ),
        "{read:?}"
    );
}

#[tokio::test]
async fn a_server_refusal_makes_the_connection_limit_unreadable_with_its_sqlstate() {
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let missing = perennial_core_store::test_support::with_database(
        &url,
        &format!("perennial_missing_{}", uuid::Uuid::new_v4().simple()),
    );
    let pool = core_pool_for(&missing, Duration::from_secs(10));

    let read = read_connection_limit_on(&pool, StatementLog::Off).await;

    match &read {
        Err(ConnectionLimitUnreadable::Database(BrokerError::Statement(
            perennial_core_db::db::StatementFailure::NotSent {
                cause:
                    perennial_core_db::db::NotSentCause::Checkout(
                        perennial_core_db::db::CheckoutFailure::ConnectFailed {
                            cause: connect,
                            ..
                        },
                    ),
                ..
            },
        ))) => match &connect.cause {
            perennial_core_db::db::ConnectFailure::ServerRefused(error) => {
                assert_eq!(error.code().code(), "3D000", "{error}");
            }
            _ => panic!("expected the server's refusal, got {read:?}"),
        },
        other => panic!("expected the server's refusal, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_server_makes_the_connection_limit_time_out_at_its_bound() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let port = silent.local_addr().expect("bound address").port();
    let held = tokio::spawn(async move { silent.accept().await });
    let connect_bound = CONNECTION_LIMIT_READ_TIMEOUT * 6;
    let pool = core_pool_for(
        &format!(
            "postgresql://postgres:none@127.0.0.1:{port}/none?connect_timeout={}",
            connect_bound.as_secs()
        ),
        connect_bound,
    );

    let read = read_connection_limit_on(&pool, StatementLog::Off).await;

    held.abort();
    match read {
        Err(ConnectionLimitUnreadable::TimedOut { bound }) => {
            assert_eq!(bound, CONNECTION_LIMIT_READ_TIMEOUT);
        }
        other => panic!("expected timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn boot_with_an_unreadable_limit_logs_one_warning() {
    let fit = boot_connection_fit_on(
        &isolated_only(1),
        WorkerWorkloadKind::TasksOnly,
        &direct(),
        &unreachable_pool(),
        StatementLog::Off,
    )
    .await;

    assert!(
        matches!(fit, BootConnectionFit::LimitUnreadable(_)),
        "{fit:?}"
    );
    let record = boot_connection_log("batch", &fit);
    assert_eq!(record.level, BootLogLevel::Warning);
    assert!(
        record.message.starts_with(
            "Worker profile 'batch': the server connection limit could not be read \
             (reading the server connection limit failed: "
        ),
        "{}",
        record.message
    );
    assert!(
        record
            .message
            .ends_with("; the connections of this worker were not compared with it"),
        "{}",
        record.message
    );
}
