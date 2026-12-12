//! The core handle configuration of a child from its init frame: the producer
//! manifest of the child's pool and its pool profile.
//!
//! Plain task children carry `database: None` in their init frame and never
//! open a child database pool. Workflow wake-up children carry
//! `database: Some(...)` with the parent's connection settings.

use super::host::{
    kept_open_of, pool_of, OwnWritesPool, CHILD_POOL_CHECKOUT_WAIT_SECONDS, CHILD_POOL_MAX_AGE,
};
use crate::broker::PoolProfile;
use crate::core::config::app_databases::AppDatabases;
use crate::manifest::{
    DatabaseManifest, DatabaseUrl, ManifestVersion, PoolConnections, PoolSize, ProducerManifest,
    SchemaMode, SendManifest, SessionDatabase, WholeSeconds,
};
use crate::worker::executor::protocol::{InitFrame, ServerSessions};

/// What the core handle of a worker's child connects with when database access
/// is configured in its init frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildHandleSetup {
    /// The producer manifest of the child's pool.
    pub manifest: ProducerManifest,
    /// The pool of the child kind: `min_size` connections kept open, and
    /// with `check` a ping of every pooled connection at checkout.
    pub profile: PoolProfile,
}

/// Why an init frame yields no child database handle setup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ChildHandleRefused {
    /// The init frame of a handler child: it runs no task and has no child DB pool.
    #[error("a handler child has no core handle: it runs no task")]
    HandlerChild,
    /// The init frame omitted database settings (plain task child: zero child DB pool).
    #[error("a plain task child has no database configuration: zero child DB pool")]
    NoDatabase,
}

/// The core handle setup of the child that `init` boots, when it declares both
/// a task child kind and a database configuration. Pure.
pub fn child_handle_setup(init: &InitFrame) -> Result<ChildHandleSetup, ChildHandleRefused> {
    let pool = match pool_of(init.child_kind) {
        OwnWritesPool::Pool(pool) => pool,
        OwnWritesPool::NoOwnWrites => return Err(ChildHandleRefused::HandlerChild),
    };
    let database = init
        .database
        .as_ref()
        .ok_or(ChildHandleRefused::NoDatabase)?;
    let connections = u32::try_from(pool.max_size.get())
        .ok()
        .and_then(|count| PoolSize::try_from(count).ok())
        .expect("a child pool max_size is from 1 to MAX_CHILD_POOL_CONNECTIONS");
    let no_overflow = PoolConnections::try_from(0).expect("0 is a connection count");
    let (session_database, pgbouncer_transaction_mode) = match &database.connection.server_sessions
    {
        ServerSessions::Kept => (SessionDatabase::SameAsDatabaseUrl, false),
        ServerSessions::PgBouncerTransactionMode {
            session_database_url,
        } => (
            SessionDatabase::Separate {
                url: DatabaseUrl::new(session_database_url.as_str().to_owned()),
            },
            true,
        ),
    };
    Ok(ChildHandleSetup {
        manifest: ProducerManifest {
            manifest_version: ManifestVersion::CURRENT,
            database: DatabaseManifest {
                database_url: DatabaseUrl::new(database.database_url.as_str().to_owned()),
                session_database,
                pgbouncer_transaction_mode,
                pool_pre_ping: pool.check,
                pool_size: connections,
                max_overflow: no_overflow,
                pool_timeout_seconds: WholeSeconds::from_secs(CHILD_POOL_CHECKOUT_WAIT_SECONDS),
                pool_recycle: CHILD_POOL_MAX_AGE,
                echo: false,
                tcp_keepalives: database.connection.tcp_keepalives,
                tcp_user_timeout: database.connection.tcp_user_timeout,
            },
            schema: SchemaMode::AssumeInitialized,
            send: SendManifest {
                retain_rerun_input_default: false,
            },
            app_databases: AppDatabases::none().manifest(),
        },
        profile: PoolProfile::Child {
            kept_open: kept_open_of(pool),
            check: pool.check,
        },
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use crate::core::config::socket::{TcpKeepalivesConfig, TcpUserTimeoutConfig};
    use crate::db::KeptOpen;
    use crate::worker::executor::protocol::{
        ChildConnection, ChildDatabaseInit, ChildKind, ChildLogLevel, ChildPool, ChildProgram,
        DatabaseUrl as InitUrl, HandlerChild, IsolatedChild, MemoryLimit, PoolMaxSize, PoolMinSize,
        SharedThreadChild, TaskSendPool, ThreadSeats,
    };

    fn init(child_kind: ChildKind, database: Option<ChildDatabaseInit>) -> InitFrame {
        InitFrame {
            program: ChildProgram::Host,
            log_level: ChildLogLevel::Info,
            database,
            process_name: "horsies-child".to_owned(),
            start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
            stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
                1_048_576,
            )
            .expect("1 MiB is a stored value limit"),
            child_kind,
            notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        }
    }

    fn db(connection: ChildConnection) -> ChildDatabaseInit {
        ChildDatabaseInit {
            database_url: InitUrl::new("postgresql://user:secret@db:5432/app".to_owned()),
            connection,
        }
    }

    fn pool(min_size: u64, max_size: u64, check: bool) -> ChildPool {
        ChildPool {
            min_size: PoolMinSize::new(min_size).expect("a min_size inside its bounds"),
            max_size: PoolMaxSize::new(max_size).expect("a max_size inside its bounds"),
            check,
        }
    }

    #[test]
    fn the_handle_takes_the_pool_of_the_child_kind_and_the_connection_of_the_frame() {
        let setup = child_handle_setup(&init(
            ChildKind::Isolated(IsolatedChild {
                pool: pool(1, 3, true),
                task_send_pool: TaskSendPool::new(2).expect("a task-send pool"),
            }),
            Some(db(ChildConnection::default())),
        ))
        .expect("a task child with database config has a core handle setup");
        let database = &setup.manifest.database;
        assert_eq!(
            database.database_url.expose(),
            "postgresql://user:secret@db:5432/app"
        );
        assert_eq!(
            database.session_database,
            SessionDatabase::SameAsDatabaseUrl
        );
        assert!(!database.pgbouncer_transaction_mode);
        assert!(database.pool_pre_ping);
        assert_eq!(database.pool_size.get(), 3);
        assert_eq!(database.max_overflow.get(), 0);
        assert_eq!(
            database.pool_timeout_seconds.get(),
            CHILD_POOL_CHECKOUT_WAIT_SECONDS
        );
        assert_eq!(database.pool_recycle, CHILD_POOL_MAX_AGE);
        assert_eq!(database.tcp_keepalives, TcpKeepalivesConfig::default());
        assert_eq!(database.tcp_user_timeout, TcpUserTimeoutConfig::default());
        assert_eq!(setup.manifest.schema, SchemaMode::AssumeInitialized);
        assert_eq!(
            setup.profile,
            PoolProfile::Child {
                kept_open: KeptOpen::Connections(NonZeroU32::new(1).expect("1 is above 0")),
                check: true,
            }
        );
    }

    #[test]
    fn transaction_mode_names_the_session_url_and_a_zero_min_size_keeps_none() {
        let connection = ChildConnection {
            tcp_keepalives: TcpKeepalivesConfig::Off,
            tcp_user_timeout: TcpUserTimeoutConfig::SystemDefault,
            server_sessions: ServerSessions::PgBouncerTransactionMode {
                session_database_url: InitUrl::new(
                    "postgresql://user:secret@direct/app".to_owned(),
                ),
            },
        };
        let setup = child_handle_setup(&init(
            ChildKind::SharedThread(SharedThreadChild {
                seats: ThreadSeats::new(4).expect("thread seats"),
                pool: pool(0, 2, false),
                task_send_pool: TaskSendPool::new(1).expect("a task-send pool"),
                max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMs::new(15_000)
                    .expect("15 s is a drain time"),
                database_step_connections:
                    crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                        .expect("0 is a database step pool size"),
                recycle_above: MemoryLimit::Off,
            }),
            Some(db(connection)),
        ))
        .expect("a shared thread child with database config has a core handle setup");
        let database = &setup.manifest.database;
        assert!(database.pgbouncer_transaction_mode);
        match &database.session_database {
            SessionDatabase::Separate { url } => {
                assert_eq!(url.expose(), "postgresql://user:secret@direct/app");
            }
            SessionDatabase::SameAsDatabaseUrl => panic!("transaction mode names its session URL"),
        }
        assert_eq!(database.tcp_keepalives, TcpKeepalivesConfig::Off);
        assert_eq!(
            database.tcp_user_timeout,
            TcpUserTimeoutConfig::SystemDefault
        );
        assert!(!database.pool_pre_ping);
        assert_eq!(
            setup.profile,
            PoolProfile::Child {
                kept_open: KeptOpen::NoConnections,
                check: false,
            }
        );
    }

    #[test]
    fn a_plain_task_child_with_no_database_has_no_core_handle() {
        let refused = child_handle_setup(&init(
            ChildKind::Isolated(IsolatedChild {
                pool: pool(0, 1, false),
                task_send_pool: TaskSendPool::new(1).expect("a task-send pool"),
            }),
            None,
        ));
        assert_eq!(refused, Err(ChildHandleRefused::NoDatabase));
    }

    #[test]
    fn a_handler_child_has_no_core_handle() {
        let refused = child_handle_setup(&init(
            ChildKind::Handler(HandlerChild {
                task_send_pool: TaskSendPool::new(1).expect("a task-send pool"),
            }),
            None,
        ));
        assert_eq!(refused, Err(ChildHandleRefused::HandlerChild));
    }
}
