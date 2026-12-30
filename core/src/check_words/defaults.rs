//! The defaults that the definitions of an app use: the one list that
//! `check` gives to every client.
//!
//! Defaults live in the core only. A client sends "not set" for every option
//! the user did not set; a definition uses a default exactly when that option
//! was not set by the user (an explicit value equal to the default is a user
//! choice, not a default).
//!
//! The default values are:
//! - queue: [`DEFAULT_QUEUE_NAME`], priority [`DEFAULT_QUEUE_PRIORITY`];
//! - retry: none (at most one attempt);
//! - retention: the default retention of the definitions
//!   ([`effective_default_retention`]: `DeclaredDefinitions::default_retention`,
//!   or [`DEFAULT_DEFINITION_RETENTION_DAYS`] when not set);
//! - cancel grace: [`DEFAULT_CANCEL_GRACE_MICROS`] for `SHARED_ASYNC` and for
//!   `ISOLATED` unless `on_stop_request` is `LeaveToBody`;
//! - output limit: [`DEFAULT_OUTPUT_LIMIT_BYTES`] for each attempt.
//!
//! Each option applies where its definition has it: a queued task has the
//! queue, the retry, the retention, the output limit and (when its mode and
//! stop policy take a grace) the cancel grace; a database step task has the retry; a workflow
//! version has the queue of its wake-ups and the retention.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::check_words::client_problem::CheckSubject;
use crate::check_words::declared::{
    DeclaredCancelGrace, DeclaredDefinitions, DeclaredNumber, DeclaredOnStopRequest,
    DeclaredOutputLimit, DeclaredRetention, DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry,
    DeclaredWorkflowVersion,
};
use crate::core::config::queue::{DEFAULT_QUEUE_NAME, DEFAULT_QUEUE_PRIORITY};
use crate::core::task::execution::ExecutionMode;
use crate::core::task::{DEFAULT_CANCEL_GRACE_MICROS, DEFAULT_OUTPUT_LIMIT_BYTES};

pub use super::generated_defaults::DEFAULT_DEFINITION_RETENTION_DAYS;

/// An option of a definition that has a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefaultedOption {
    Queue,
    Retry,
    Retention,
    CancelGrace,
    OutputLimit,
}

impl DefaultedOption {
    /// Every option, in the order that a definition lists them.
    pub const ALL: [DefaultedOption; 5] = [
        DefaultedOption::Queue,
        DefaultedOption::Retry,
        DefaultedOption::Retention,
        DefaultedOption::CancelGrace,
        DefaultedOption::OutputLimit,
    ];

    /// The wire text of the option. Pure.
    pub const fn as_text(self) -> &'static str {
        match self {
            DefaultedOption::Queue => "QUEUE",
            DefaultedOption::Retry => "RETRY",
            DefaultedOption::Retention => "RETENTION",
            DefaultedOption::CancelGrace => "CANCEL_GRACE",
            DefaultedOption::OutputLimit => "OUTPUT_LIMIT",
        }
    }
}

/// A default that a definition uses, with its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsedDefault {
    /// The default queue: [`DEFAULT_QUEUE_NAME`], priority
    /// [`DEFAULT_QUEUE_PRIORITY`].
    Queue,
    /// No retry: the first failed attempt ends the run.
    Retry,
    /// The effective default retention of the definitions.
    Retention(DeclaredRetention),
    /// The cancel grace [`DEFAULT_CANCEL_GRACE_MICROS`].
    CancelGrace,
    /// The output limit [`DEFAULT_OUTPUT_LIMIT_BYTES`].
    OutputLimit,
}

impl UsedDefault {
    /// The option that this default is the value of. Pure.
    pub const fn option(&self) -> DefaultedOption {
        match self {
            UsedDefault::Queue => DefaultedOption::Queue,
            UsedDefault::Retry => DefaultedOption::Retry,
            UsedDefault::Retention(_) => DefaultedOption::Retention,
            UsedDefault::CancelGrace => DefaultedOption::CancelGrace,
            UsedDefault::OutputLimit => DefaultedOption::OutputLimit,
        }
    }

    /// The value as `check` prints it: `default (priority 50)`,
    /// `none (at most one attempt)`, `7 days`, `forever`, `5 s`, `1 GiB`. Pure.
    pub fn value_text(&self) -> String {
        match self {
            UsedDefault::Queue => {
                format!("{DEFAULT_QUEUE_NAME} (priority {DEFAULT_QUEUE_PRIORITY})")
            }
            UsedDefault::Retry => "none (at most one attempt)".to_owned(),
            UsedDefault::Retention(DeclaredRetention::Forever) => "forever".to_owned(),
            UsedDefault::Retention(DeclaredRetention::Days(days)) if days.is(1) => {
                "1 day".to_owned()
            }
            UsedDefault::Retention(DeclaredRetention::Days(days)) => format!("{days} days"),
            UsedDefault::CancelGrace => seconds_text(DEFAULT_CANCEL_GRACE_MICROS),
            UsedDefault::OutputLimit => {
                format!("{} GiB", DEFAULT_OUTPUT_LIMIT_BYTES.get() >> 30)
            }
        }
    }
}

/// A length in microseconds as whole seconds when it is whole seconds, and
/// as microseconds otherwise. Pure.
pub(crate) fn seconds_text(micros: u64) -> String {
    match micros % 1_000_000 {
        0 => format!("{} s", micros / 1_000_000),
        _ => format!("{micros} us"),
    }
}

/// The defaults that one definition uses: at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionDefaults {
    /// The task or the workflow version.
    pub subject: CheckSubject,
    /// The defaults, in the order of [`DefaultedOption::ALL`]; never empty.
    pub used: Vec<UsedDefault>,
}

impl DefinitionDefaults {
    /// The defaults of `subject`, or none when it uses no default. Pure.
    fn of(subject: CheckSubject, used: Vec<UsedDefault>) -> Option<Self> {
        match used.is_empty() {
            true => None,
            false => Some(Self { subject, used }),
        }
    }
}

/// The effective default retention of `definitions`: its own
/// `default_retention`, or [`DEFAULT_DEFINITION_RETENTION_DAYS`] when not set.
/// Pure.
pub(crate) fn effective_default_retention(definitions: &DeclaredDefinitions) -> DeclaredRetention {
    definitions
        .default_retention
        .clone()
        .unwrap_or(DeclaredRetention::Days(DeclaredNumber::Whole(
            DEFAULT_DEFINITION_RETENTION_DAYS,
        )))
}

/// Whether `mode` and `on_stop_request` take the core default cancel grace when
/// none was set by the user: `SHARED_ASYNC` always, `ISOLATED` unless
/// `LeaveToBody`, and never `SHARED_THREAD`. Pure.
pub(crate) const fn mode_takes_default_cancel_grace(
    mode: ExecutionMode,
    on_stop_request: DeclaredOnStopRequest,
) -> bool {
    match (mode, on_stop_request) {
        (ExecutionMode::SharedAsync, _) => true,
        (ExecutionMode::Isolated, DeclaredOnStopRequest::LeaveToBody) => false,
        (
            ExecutionMode::Isolated,
            DeclaredOnStopRequest::NotSet | DeclaredOnStopRequest::KillAfterGrace,
        ) => true,
        (ExecutionMode::SharedThread, _) => false,
    }
}

/// The effective cancel grace of a queued task: leaves explicit values intact
/// and applies [`DEFAULT_CANCEL_GRACE_MICROS`] when not set and the mode and
/// stop policy take one. Pure.
pub(crate) fn effective_cancel_grace(
    mode: ExecutionMode,
    on_stop_request: DeclaredOnStopRequest,
    grace: &DeclaredCancelGrace,
) -> DeclaredCancelGrace {
    match grace {
        DeclaredCancelGrace::Microseconds(micros) => {
            DeclaredCancelGrace::Microseconds(micros.clone())
        }
        DeclaredCancelGrace::NotSet if mode_takes_default_cancel_grace(mode, on_stop_request) => {
            match i64::try_from(DEFAULT_CANCEL_GRACE_MICROS) {
                Ok(micros) => DeclaredCancelGrace::Microseconds(DeclaredNumber::Whole(micros)),
                Err(_) => panic!("DEFAULT_CANCEL_GRACE_MICROS fits i64"),
            }
        }
        DeclaredCancelGrace::NotSet => DeclaredCancelGrace::NotSet,
    }
}

/// Whether a retry policy was not set by the user. Pure.
const fn is_retry_not_set(retry: &DeclaredTaskRetry) -> bool {
    match retry {
        DeclaredTaskRetry::NotSet => true,
        DeclaredTaskRetry::NoRetry | DeclaredTaskRetry::RetryOn { .. } => false,
    }
}

/// Whether a queued task used the default cancel grace (not set by the user,
/// and its mode and stop policy take one). Pure.
const fn uses_default_cancel_grace(
    grace: &DeclaredCancelGrace,
    mode: ExecutionMode,
    on_stop_request: DeclaredOnStopRequest,
) -> bool {
    match grace {
        DeclaredCancelGrace::NotSet => mode_takes_default_cancel_grace(mode, on_stop_request),
        DeclaredCancelGrace::Microseconds(_) => false,
    }
}

/// The defaults that `task` uses. Pure.
fn task_defaults(definitions: &DeclaredDefinitions, task: &DeclaredTask) -> Vec<UsedDefault> {
    let mut used = Vec::new();
    match &task.placement {
        DeclaredTaskPlacement::Queued {
            queue_name,
            execution_mode,
            cancel_grace,
            on_stop_request,
            output_limit,
            retention,
            ..
        } => {
            if queue_name.is_none() {
                used.push(UsedDefault::Queue);
            }
            if is_retry_not_set(&task.retry) {
                used.push(UsedDefault::Retry);
            }
            if retention.is_none() {
                used.push(UsedDefault::Retention(effective_default_retention(
                    definitions,
                )));
            }
            if uses_default_cancel_grace(cancel_grace, *execution_mode, *on_stop_request) {
                used.push(UsedDefault::CancelGrace);
            }
            if *output_limit == DeclaredOutputLimit::NotSet {
                used.push(UsedDefault::OutputLimit);
            }
        }
        DeclaredTaskPlacement::DatabaseStep => {
            if is_retry_not_set(&task.retry) {
                used.push(UsedDefault::Retry);
            }
        }
    }
    used
}

/// The defaults that `version` uses. Pure.
fn version_defaults(
    definitions: &DeclaredDefinitions,
    version: &DeclaredWorkflowVersion,
) -> Vec<UsedDefault> {
    let mut used = Vec::new();
    if version.wake_up_queue.is_none() {
        used.push(UsedDefault::Queue);
    }
    if version.retention.is_none() {
        used.push(UsedDefault::Retention(effective_default_retention(
            definitions,
        )));
    }
    used
}

/// The defaults that each definition uses: the tasks in their order, then
/// the workflow versions in their order. A definition that uses no default
/// is not listed. Pure.
///
/// Reads the declared form as it is. `check` calls it for definitions that
/// passed every rule, so each number is inside its bound.
pub fn used_defaults(definitions: &DeclaredDefinitions) -> Vec<DefinitionDefaults> {
    let of_tasks = definitions.tasks.iter().filter_map(|task| {
        DefinitionDefaults::of(
            CheckSubject::Task {
                name: task.name.clone(),
            },
            task_defaults(definitions, task),
        )
    });
    let of_versions = definitions.workflow_versions.iter().filter_map(|version| {
        DefinitionDefaults::of(
            CheckSubject::WorkflowVersion {
                name: version.workflow_name.clone(),
                version: version.version.clone(),
            },
            version_defaults(definitions, version),
        )
    });
    of_tasks.chain(of_versions).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::check::static_tests::{clean_definitions, code_of};
    use crate::check::{check_definitions, DefinitionInputs};
    use crate::core::client_family::ClientFamily;

    fn task_subject(name: &str) -> CheckSubject {
        CheckSubject::Task {
            name: name.to_owned(),
        }
    }

    fn version_subject(name: &str) -> CheckSubject {
        CheckSubject::WorkflowVersion {
            name: name.to_owned(),
            version: DeclaredNumber::Whole(1),
        }
    }

    fn days(count: i64) -> DeclaredRetention {
        DeclaredRetention::Days(DeclaredNumber::Whole(count))
    }

    fn unset_all(declared: &mut DeclaredDefinitions) {
        declared.default_retention = None;
        for task in &mut declared.tasks {
            task.retry = DeclaredTaskRetry::NotSet;
            if let DeclaredTaskPlacement::Queued {
                queue_name,
                cancel_grace,
                on_stop_request,
                retention,
                ..
            } = &mut task.placement
            {
                *queue_name = None;
                *cancel_grace = DeclaredCancelGrace::NotSet;
                *on_stop_request = DeclaredOnStopRequest::NotSet;
                *retention = None;
            }
        }
        for version in &mut declared.workflow_versions {
            version.wake_up_queue = None;
            version.wake_up_priority = None;
            version.retention = None;
        }
    }

    #[test]
    fn a_definition_with_no_option_set_uses_every_default_that_it_has() {
        let mut declared = DeclaredDefinitions::widened_for_test(&clean_definitions());
        unset_all(&mut declared);
        let listed = used_defaults(&declared);
        assert_eq!(
            listed,
            vec![
                DefinitionDefaults {
                    subject: task_subject("t.a"),
                    used: vec![
                        UsedDefault::Queue,
                        UsedDefault::Retry,
                        UsedDefault::Retention(days(7)),
                        UsedDefault::CancelGrace,
                        UsedDefault::OutputLimit,
                    ],
                },
                DefinitionDefaults {
                    subject: task_subject("t.b"),
                    used: vec![
                        UsedDefault::Queue,
                        UsedDefault::Retry,
                        UsedDefault::Retention(days(7)),
                        UsedDefault::CancelGrace,
                        UsedDefault::OutputLimit,
                    ],
                },
                DefinitionDefaults {
                    subject: version_subject("wf.g"),
                    used: vec![UsedDefault::Queue, UsedDefault::Retention(days(7))],
                },
                DefinitionDefaults {
                    subject: version_subject("wf.d"),
                    used: vec![UsedDefault::Queue, UsedDefault::Retention(days(7))],
                },
            ]
        );
    }

    #[test]
    fn an_explicit_value_equal_to_the_default_is_not_listed_as_a_default() {
        let declared = DeclaredDefinitions::widened_for_test(&clean_definitions());
        // `widened_for_test` sets queue, retention, and retry explicitly, and
        // leaves cancel_grace and output_limit NotSet.
        let mut explicit = declared;
        for task in &mut explicit.tasks {
            if let DeclaredTaskPlacement::Queued {
                cancel_grace,
                output_limit,
                ..
            } = &mut task.placement
            {
                *output_limit = DeclaredOutputLimit::AtMost(DeclaredNumber::Whole(
                    i64::try_from(DEFAULT_OUTPUT_LIMIT_BYTES.get()).expect("fits"),
                ));
                *cancel_grace = DeclaredCancelGrace::Microseconds(DeclaredNumber::Whole(
                    i64::try_from(DEFAULT_CANCEL_GRACE_MICROS).expect("fits"),
                ));
            }
        }
        assert!(used_defaults(&explicit).is_empty());
    }

    #[test]
    fn isolated_with_leave_to_body_takes_no_default_cancel_grace() {
        let mut declared = DeclaredDefinitions::widened_for_test(&clean_definitions());
        unset_all(&mut declared);
        if let DeclaredTaskPlacement::Queued {
            on_stop_request, ..
        } = &mut declared.tasks[1].placement
        {
            *on_stop_request = DeclaredOnStopRequest::LeaveToBody;
        }
        assert_eq!(
            effective_cancel_grace(
                ExecutionMode::Isolated,
                DeclaredOnStopRequest::LeaveToBody,
                &DeclaredCancelGrace::NotSet,
            ),
            DeclaredCancelGrace::NotSet
        );
        assert_eq!(
            effective_cancel_grace(
                ExecutionMode::Isolated,
                DeclaredOnStopRequest::KillAfterGrace,
                &DeclaredCancelGrace::NotSet,
            ),
            DeclaredCancelGrace::Microseconds(DeclaredNumber::Whole(5_000_000))
        );
        let listed = used_defaults(&declared);
        let tb = listed
            .iter()
            .find(|entry| entry.subject == task_subject("t.b"))
            .expect("t.b listed");
        assert_eq!(
            tb.used,
            vec![
                UsedDefault::Queue,
                UsedDefault::Retry,
                UsedDefault::Retention(days(7)),
                UsedDefault::OutputLimit,
            ]
        );
    }

    #[test]
    fn a_database_step_task_uses_only_the_default_retry() {
        let mut declared = DeclaredDefinitions::widened_for_test(&clean_definitions());
        unset_all(&mut declared);
        declared.tasks[1].placement = DeclaredTaskPlacement::DatabaseStep;
        let listed = used_defaults(&declared);
        let tb = listed
            .iter()
            .find(|entry| entry.subject == task_subject("t.b"))
            .expect("t.b listed");
        assert_eq!(tb.used, vec![UsedDefault::Retry]);
    }

    #[test]
    fn a_custom_default_retention_is_printed_for_unset_definitions() {
        let mut declared = DeclaredDefinitions::widened_for_test(&clean_definitions());
        unset_all(&mut declared);
        declared.default_retention = Some(days(30));
        let listed = used_defaults(&declared);
        assert!(listed[0].used.contains(&UsedDefault::Retention(days(30))));
    }

    #[test]
    fn each_default_gives_its_option_and_its_printed_value() {
        let cases = [
            (
                UsedDefault::Queue,
                DefaultedOption::Queue,
                "default (priority 50)",
            ),
            (
                UsedDefault::Retry,
                DefaultedOption::Retry,
                "none (at most one attempt)",
            ),
            (
                UsedDefault::Retention(days(7)),
                DefaultedOption::Retention,
                "7 days",
            ),
            (
                UsedDefault::Retention(days(1)),
                DefaultedOption::Retention,
                "1 day",
            ),
            (
                UsedDefault::Retention(DeclaredRetention::Forever),
                DefaultedOption::Retention,
                "forever",
            ),
            (
                UsedDefault::CancelGrace,
                DefaultedOption::CancelGrace,
                "5 s",
            ),
            (
                UsedDefault::OutputLimit,
                DefaultedOption::OutputLimit,
                "1 GiB",
            ),
        ];
        for (used, option, text) in cases {
            assert_eq!(used.option(), option);
            assert_eq!(used.value_text(), text);
        }
        let texts: Vec<&str> = DefaultedOption::ALL.map(DefaultedOption::as_text).to_vec();
        assert_eq!(
            texts,
            [
                "QUEUE",
                "RETRY",
                "RETENTION",
                "CANCEL_GRACE",
                "OUTPUT_LIMIT"
            ]
        );
    }

    #[test]
    fn a_cancel_grace_with_a_part_below_a_second_prints_in_microseconds() {
        assert_eq!(seconds_text(5_000_000), "5 s");
        assert_eq!(seconds_text(1_500_000), "1500000 us");
    }

    #[test]
    fn check_definitions_gives_the_defaults_of_a_passed_check() {
        let narrow = clean_definitions();
        let code = code_of(&narrow);
        let mut declared = DeclaredDefinitions::widened_for_test(&narrow);
        unset_all(&mut declared);
        let inputs = DefinitionInputs {
            family: ClientFamily::Python,
            definitions: &declared,
            code: &code,
            blueprints: &[],
            body_scans: &[],
            record_unions: &[],
            host_problems: &[],
        };
        let passed = check_definitions(&inputs).expect("the clean fixture passes");
        assert_eq!(passed.defaults, used_defaults(&declared));
        assert_eq!(passed.defaults.len(), 4);
    }
}
