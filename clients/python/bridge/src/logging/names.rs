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

use perennial_core::telemetry::logs::logger_name;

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

/// The name of the crate of this extension, with which the target of its own events begins.
const OWN_CRATE: &str = "_core";

/// The logger of a target, or `None` for a target of another crate. The core
/// has the one table of the targets and their loggers ([`logger_name`]); this
/// extension adds only its own modules. Pure.
pub fn route(target: &str) -> Option<LoggerName> {
    if target.split("::").next() == Some(OWN_CRATE) {
        return Some(LoggerName::Bridge);
    }
    let name = logger_name(target)?;
    LoggerName::ALL
        .into_iter()
        .find(|logger| logger.python_name() == name)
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

    /// The core is several crates, and a module keeps its logger in each of them.
    #[test]
    fn a_module_in_another_crate_of_the_core_keeps_its_logger() {
        let cases = [
            (
                "perennial_core_worker::worker::claim_pass",
                LoggerName::Worker,
            ),
            (
                "perennial_core_worker::worker::scheduler::state",
                LoggerName::SchedulerState,
            ),
            ("perennial_core_store::broker::claims", LoggerName::Broker),
            (
                "perennial_core_durable::durable::frontier",
                LoggerName::WorkflowEngine,
            ),
            (
                "perennial_core_model::core::config::payload",
                LoggerName::App,
            ),
            ("perennial_core_db::process_runtime", LoggerName::Core),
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
