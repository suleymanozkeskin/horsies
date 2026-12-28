//! The closed set of loggers that core records go to, and the routes from
//! Rust event targets to them.
//!
//! The names are those of the Python client (`perennial.<component>`), so a
//! record has the same logger in every client.
//!
//! A core event's target is its Rust module path (for example
//! `perennial_core::broker::postgres`) unless the event names one. An event
//! that names a logger of the set (for example `perennial.db`) goes to that
//! logger. Otherwise the routes map each target prefix to the logger of the
//! same component. An event whose target is neither is not forwarded: it
//! comes from another crate.
//!
//! `perennial.sql` holds the statement log of the broker: one record per
//! statement, with its name and SQL text, never its bound values.

use napi_derive::napi;

/// A logger of the `perennial` namespace.
#[napi(string_enum)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LoggerName {
    #[napi(value = "perennial.app")]
    App,
    #[napi(value = "perennial.bridge")]
    Bridge,
    #[napi(value = "perennial.broker")]
    Broker,
    #[napi(value = "perennial.cli")]
    Cli,
    #[napi(value = "perennial.codec")]
    Codec,
    #[napi(value = "perennial.core")]
    Core,
    #[napi(value = "perennial.db")]
    Db,
    #[napi(value = "perennial.lifecycle")]
    Lifecycle,
    #[napi(value = "perennial.listener")]
    Listener,
    #[napi(value = "perennial.monitoring")]
    Monitoring,
    #[napi(value = "perennial.scheduler")]
    Scheduler,
    #[napi(value = "perennial.scheduler.state")]
    SchedulerState,
    #[napi(value = "perennial.sql")]
    Sql,
    /// The faults of the telemetry of the package: a span that it did not
    /// make (the logger of the Python client for them).
    #[napi(value = "perennial.telemetry")]
    Telemetry,
    #[napi(value = "perennial.web")]
    Web,
    #[napi(value = "perennial.worker")]
    Worker,
    #[napi(value = "perennial.workflow.engine")]
    WorkflowEngine,
    #[napi(value = "perennial.workflow.handle")]
    WorkflowHandle,
    #[napi(value = "perennial.workflow.recovery")]
    WorkflowRecovery,
}

impl LoggerName {
    /// The number of loggers.
    pub const COUNT: usize = 19;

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
        Self::Telemetry,
        Self::Web,
        Self::Worker,
        Self::WorkflowEngine,
        Self::WorkflowHandle,
        Self::WorkflowRecovery,
    ];

    /// The dotted name of the logger, as a record and an event target name
    /// it.
    pub const fn dotted_name(self) -> &'static str {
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
            Self::Telemetry => "perennial.telemetry",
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
    // The module paths of this addon.
    ("perennial_native", LoggerName::Bridge),
    ("perennial_core", LoggerName::Core),
];

/// The logger of a target, or `None` for a target of another crate. A
/// target that is the dotted name of a logger goes to that logger; any other
/// target goes through the prefix routes. Pure.
pub fn route(target: &str) -> Option<LoggerName> {
    LoggerName::ALL
        .into_iter()
        .find(|logger| logger.dotted_name() == target)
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
            assert!(logger.dotted_name().starts_with("perennial."), "{logger:?}");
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
            ("perennial_native::call::guard", LoggerName::Bridge),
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
        assert_eq!(route("perennial.db"), Some(LoggerName::Db));
        assert_eq!(route("perennial.listener"), Some(LoggerName::Listener));
        for logger in LoggerName::ALL {
            assert_eq!(route(logger.dotted_name()), Some(logger), "{logger:?}");
        }
    }

    #[test]
    fn the_statement_log_goes_to_its_own_logger() {
        assert_eq!(route("perennial.sql"), Some(LoggerName::Sql));
        assert_ne!(route("perennial.sql"), route("perennial.db"));
    }

    #[test]
    fn the_named_targets_of_the_lifecycle_writes_reach_their_loggers() {
        assert_eq!(route("perennial.broker"), Some(LoggerName::Broker));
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
        assert_eq!(route("perennial_native_extra"), None);
    }

    #[test]
    fn a_target_of_another_crate_is_not_forwarded() {
        assert_eq!(route("sqlx::query"), None);
        assert_eq!(route("tokio::runtime"), None);
        assert_eq!(route("napi::bindgen_runtime"), None);
    }
}
