//! The closed set of Python loggers that core records go to, and the routes
//! from Rust event targets to them.
//!
//! A core event's target is its Rust module path (for example
//! `perennial_core::broker::postgres`) unless the event names one. An event
//! that names the Python name of a logger of the set (for example
//! `perennial.db`) goes to that logger. Otherwise the routes map each target
//! prefix to the logger of the same component in Python
//! (`perennial.<component>`, `clients/python/perennial/core/logging.py`). An event whose target
//! is neither is not forwarded: it comes from another crate.
//!
//! `perennial.sql` holds the statement log of the broker (`echo=True`): one
//! record per statement, with its name and SQL text, never its bound values.
//! It is a logger of its own, so the statement log is turned on and off
//! apart from the connection records of `perennial.db`, as Python's `echo`
//! goes to SQLAlchemy's own `sqlalchemy.engine` logger.

/// A Python logger of the `perennial` namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LoggerName {
    App,
    Bridge,
    Broker,
    Cli,
    Codec,
    Core,
    Db,
    Lifecycle,
    Listener,
    Monitoring,
    Scheduler,
    SchedulerState,
    Sql,
    Web,
    Worker,
    WorkflowEngine,
    WorkflowHandle,
    WorkflowRecovery,
}

impl LoggerName {
    /// The number of loggers.
    pub const COUNT: usize = 18;

    /// Every logger, in declaration order.
    pub const ALL: [LoggerName; Self::COUNT] = [
        Self::App,
        Self::Bridge,
        Self::Broker,
        Self::Cli,
        Self::Codec,
        Self::Core,
        Self::Db,
        Self::Lifecycle,
        Self::Listener,
        Self::Monitoring,
        Self::Scheduler,
        Self::SchedulerState,
        Self::Sql,
        Self::Web,
        Self::Worker,
        Self::WorkflowEngine,
        Self::WorkflowHandle,
        Self::WorkflowRecovery,
    ];

    /// The name that `logging.getLogger` takes.
    pub const fn python_name(self) -> &'static str {
        match self {
            Self::App => "perennial.app",
            Self::Bridge => "perennial.bridge",
            Self::Broker => "perennial.broker",
            Self::Cli => "perennial.cli",
            Self::Codec => "perennial.codec",
            Self::Core => "perennial.core",
            Self::Db => "perennial.db",
            Self::Lifecycle => "perennial.lifecycle",
            Self::Listener => "perennial.listener",
            Self::Monitoring => "perennial.monitoring",
            Self::Scheduler => "perennial.scheduler",
            Self::SchedulerState => "perennial.scheduler.state",
            Self::Sql => "perennial.sql",
            Self::Web => "perennial.web",
            Self::Worker => "perennial.worker",
            Self::WorkflowEngine => "perennial.workflow.engine",
            Self::WorkflowHandle => "perennial.workflow.handle",
            Self::WorkflowRecovery => "perennial.workflow.recovery",
        }
    }

    /// The position of this logger in [`LoggerName::ALL`].
    pub const fn index(self) -> usize {
        self as usize
    }
}

/// Target prefixes and their loggers. A prefix matches a target that equals
/// it or continues with `::`. The first match wins, so a longer prefix comes
/// before a shorter one of the same module.
const TARGET_ROUTES: [(&str, LoggerName); 21] = [
    (
        "perennial_core::broker::process_listener",
        LoggerName::Listener,
    ),
    ("perennial_core::broker::listener", LoggerName::Listener),
    ("perennial_core::broker", LoggerName::Broker),
    ("perennial_core::core::lifecycle", LoggerName::Lifecycle),
    ("perennial_core::core::codec", LoggerName::Codec),
    ("perennial_core::core::config", LoggerName::App),
    ("perennial_core::monitoring", LoggerName::Monitoring),
    ("perennial_core::web", LoggerName::Web),
    (
        "perennial_core::worker::scheduler::state",
        LoggerName::SchedulerState,
    ),
    ("perennial_core::worker::scheduler", LoggerName::Scheduler),
    ("perennial_core::worker::cli", LoggerName::Cli),
    ("perennial_core::worker", LoggerName::Worker),
    (
        "perennial_core::workflow_engine::recovery",
        LoggerName::WorkflowRecovery,
    ),
    (
        "perennial_core::workflow_engine::recovery_limit",
        LoggerName::WorkflowRecovery,
    ),
    (
        "perennial_core::workflow_engine::phase2_recovery",
        LoggerName::WorkflowRecovery,
    ),
    (
        "perennial_core::workflow_engine::query",
        LoggerName::WorkflowHandle,
    ),
    (
        "perennial_core::workflow_engine",
        LoggerName::WorkflowEngine,
    ),
    // The explicit targets of the core: the claim pass of the worker, and
    // the listener of the statement layer (`perennial_core::db`).
    ("perennial::claim", LoggerName::Worker),
    ("perennial.listener", LoggerName::Listener),
    ("_core", LoggerName::Bridge),
    ("perennial_core", LoggerName::Core),
];

/// The logger of a target, or `None` for a target of another crate. A
/// target that is the Python name of a logger goes to that logger; any other
/// target goes through the prefix routes.
pub fn route(target: &str) -> Option<LoggerName> {
    LoggerName::ALL
        .into_iter()
        .find(|logger| logger.python_name() == target)
        .or_else(|| {
            TARGET_ROUTES
                .iter()
                .find(|(prefix, _)| prefix_matches(prefix, target))
                .map(|(_, logger)| *logger)
        })
}

fn prefix_matches(prefix: &str, target: &str) -> bool {
    match target.strip_prefix(prefix) {
        Some(rest) => rest.is_empty() || rest.starts_with("::"),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_logger_sits_at_its_index() {
        for (position, logger) in LoggerName::ALL.iter().enumerate() {
            assert_eq!(logger.index(), position, "{logger:?}");
        }
    }

    #[test]
    fn every_logger_is_under_the_perennial_namespace() {
        for logger in LoggerName::ALL {
            assert!(logger.python_name().starts_with("perennial."), "{logger:?}");
        }
    }

    #[test]
    fn a_module_path_goes_to_its_component() {
        let cases = [
            ("perennial_core::broker::postgres", LoggerName::Broker),
            (
                "perennial_core::broker::process_listener",
                LoggerName::Listener,
            ),
            ("perennial.listener", LoggerName::Listener),
            (
                "perennial_core::worker::scheduler::service",
                LoggerName::Scheduler,
            ),
            (
                "perennial_core::worker::scheduler::state",
                LoggerName::SchedulerState,
            ),
            ("perennial_core::worker::worker", LoggerName::Worker),
            (
                "perennial_core::workflow_engine::recovery_limit",
                LoggerName::WorkflowRecovery,
            ),
            (
                "perennial_core::workflow_engine::engine",
                LoggerName::WorkflowEngine,
            ),
            (
                "perennial_core::core::history::maintenance::pruning",
                LoggerName::Core,
            ),
            ("perennial::claim", LoggerName::Worker),
            ("_core::bridge::blocking", LoggerName::Bridge),
            // Python `perennial.monitoring.queries` logs on
            // `get_logger('monitoring')`: the cut of a bounded list.
            (
                "perennial_core::monitoring::queries",
                LoggerName::Monitoring,
            ),
        ];
        for (target, logger) in cases {
            assert_eq!(route(target), Some(logger), "{target}");
        }
    }

    #[test]
    fn a_target_named_after_a_logger_goes_to_that_logger() {
        // The statement layer's pool and pooling check (`db/pool.rs`,
        // `db/pooling_check.rs`) and its listener (`db/listener.rs`).
        assert_eq!(route("perennial.db"), Some(LoggerName::Db));
        assert_eq!(route("perennial.listener"), Some(LoggerName::Listener));
        for logger in LoggerName::ALL {
            assert_eq!(route(logger.python_name()), Some(logger), "{logger:?}");
        }
    }

    #[test]
    fn the_statement_log_goes_to_its_own_logger() {
        // The broker's statement log (`StatementLog::Info`, `echo=True`)
        // names the target `perennial.sql`.
        assert_eq!(route("perennial.sql"), Some(LoggerName::Sql));
        assert_eq!(LoggerName::Sql.python_name(), "perennial.sql");
        assert_ne!(route("perennial.sql"), route("perennial.db"));
    }

    // The records of the switched lifecycle operations reach the logger
    // that the Python caller of the same write used.

    #[test]
    fn the_stale_running_pass_logs_on_the_broker_logger() {
        assert_eq!(route("perennial.broker"), Some(LoggerName::Broker));
    }

    #[test]
    fn the_failed_attempt_writes_log_on_the_lifecycle_logger() {
        assert_eq!(route("perennial.lifecycle"), Some(LoggerName::Lifecycle));
    }

    #[test]
    fn the_workflow_success_logs_on_the_lifecycle_logger() {
        assert_eq!(route("perennial.lifecycle"), Some(LoggerName::Lifecycle));
    }

    #[test]
    fn the_success_batch_outcomes_log_on_the_lifecycle_logger() {
        assert_eq!(route("perennial.lifecycle"), Some(LoggerName::Lifecycle));
    }

    #[test]
    fn a_dotted_target_outside_the_set_is_not_forwarded() {
        assert_eq!(route("perennial.db.pool"), None);
        assert_eq!(route("perennial.sql.statement"), None);
        assert_eq!(route("perennial.unknown"), None);
    }

    #[test]
    fn a_prefix_matches_only_at_a_module_boundary() {
        assert_eq!(route("perennial_core::workers"), Some(LoggerName::Core));
        assert_eq!(route("perennial_core_extra::broker"), None);
    }

    #[test]
    fn a_target_of_another_crate_is_not_forwarded() {
        assert_eq!(route("sqlx::query"), None);
        assert_eq!(route("tokio::runtime"), None);
    }
}
