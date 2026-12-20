//! The defaults that the definitions of an app use: the one list that
//! `check` gives to every client.
//!
//! A definition uses a default of an option when the value of the option is
//! the default value. A definition that names the default value itself uses
//! the default too: the value is the same, so the list says nothing false.
//!
//! The default values are:
//! - queue: [`DEFAULT_QUEUE_NAME`], priority [`DEFAULT_QUEUE_PRIORITY`], no cap;
//! - retry: none (at most one attempt);
//! - retention: the default retention of the definitions
//!   ([`DeclaredDefinitions::default_retention`]);
//! - cancel grace: [`DEFAULT_CANCEL_GRACE_MICROS`].
//!
//! Each option applies where its definition has it: a queued task has the
//! queue, the retry, the retention and (with a seat to cancel) the cancel
//! grace; a database step task has the retry; a workflow version has the
//! queue of its wake-ups and the retention.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::registries::ExecutionMode;
use crate::check::client_problem::CheckSubject;
use crate::check::declared::{
    DeclaredCancelGrace, DeclaredDefinitions, DeclaredQueue, DeclaredQueueCap, DeclaredRetention,
    DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry, DeclaredWorkflowVersion,
};
use crate::core::config::queue::{DEFAULT_QUEUE_NAME, DEFAULT_QUEUE_PRIORITY};
use crate::core::task::execution::GraceUse;
use crate::core::task::DEFAULT_CANCEL_GRACE_MICROS;

/// An option of a definition that has a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefaultedOption {
    Queue,
    Retry,
    Retention,
    CancelGrace,
}

impl DefaultedOption {
    /// Every option, in the order that a definition lists them.
    pub const ALL: [DefaultedOption; 4] = [
        DefaultedOption::Queue,
        DefaultedOption::Retry,
        DefaultedOption::Retention,
        DefaultedOption::CancelGrace,
    ];

    /// The wire text of the option. Pure.
    pub const fn as_text(self) -> &'static str {
        match self {
            DefaultedOption::Queue => "QUEUE",
            DefaultedOption::Retry => "RETRY",
            DefaultedOption::Retention => "RETENTION",
            DefaultedOption::CancelGrace => "CANCEL_GRACE",
        }
    }
}

/// A default that a definition uses, with its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsedDefault {
    /// The default queue: [`DEFAULT_QUEUE_NAME`], priority
    /// [`DEFAULT_QUEUE_PRIORITY`], no cap.
    Queue,
    /// No retry: the first failed attempt ends the run.
    Retry,
    /// The default retention of the definitions.
    Retention(DeclaredRetention),
    /// The cancel grace [`DEFAULT_CANCEL_GRACE_MICROS`].
    CancelGrace,
}

impl UsedDefault {
    /// The option that this default is the value of. Pure.
    pub const fn option(&self) -> DefaultedOption {
        match self {
            UsedDefault::Queue => DefaultedOption::Queue,
            UsedDefault::Retry => DefaultedOption::Retry,
            UsedDefault::Retention(_) => DefaultedOption::Retention,
            UsedDefault::CancelGrace => DefaultedOption::CancelGrace,
        }
    }

    /// The value as `check` prints it: `default (priority 50)`,
    /// `none (at most one attempt)`, `7 days`, `forever`, `5 s`. Pure.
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
            UsedDefault::CancelGrace => cancel_grace_text(DEFAULT_CANCEL_GRACE_MICROS),
        }
    }
}

/// A length in microseconds as whole seconds when it is whole seconds, and
/// as microseconds otherwise. Pure.
fn cancel_grace_text(micros: u64) -> String {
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

/// Whether the queue `name` is the default queue: it has the default name,
/// and every declaration of that name has the default priority and no cap.
/// A definition that names the default queue with no declaration of it uses
/// the default queue itself. Pure.
fn is_default_queue(queues: &[DeclaredQueue], name: &str) -> bool {
    name == DEFAULT_QUEUE_NAME
        && queues
            .iter()
            .filter(|queue| queue.name == name)
            .all(|queue| {
                queue.priority.is(i64::from(DEFAULT_QUEUE_PRIORITY))
                    && matches!(queue.cap, DeclaredQueueCap::Unlimited)
            })
}

/// Whether a task with this retry policy uses the default retry. Pure.
const fn is_default_retry(retry: &DeclaredTaskRetry) -> bool {
    match retry {
        DeclaredTaskRetry::NoRetry => true,
        DeclaredTaskRetry::RetryOn { .. } => false,
    }
}

/// Whether a queued task with this cancel grace and mode uses the default
/// cancel grace. A task with no grace and a mode that takes none uses no
/// grace at all. Pure.
fn uses_default_cancel_grace(grace: &DeclaredCancelGrace, mode: ExecutionMode) -> bool {
    match (grace, mode.grace_use()) {
        (DeclaredCancelGrace::NotSet, GraceUse::Needed) => true,
        (DeclaredCancelGrace::NotSet, GraceUse::Optional | GraceUse::NotTaken) => false,
        (
            DeclaredCancelGrace::Microseconds(micros),
            GraceUse::Needed | GraceUse::Optional | GraceUse::NotTaken,
        ) => i64::try_from(DEFAULT_CANCEL_GRACE_MICROS).is_ok_and(|default| micros.is(default)),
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
            retention,
            ..
        } => {
            if is_default_queue(&definitions.queues, queue_name) {
                used.push(UsedDefault::Queue);
            }
            if is_default_retry(&task.retry) {
                used.push(UsedDefault::Retry);
            }
            if *retention == definitions.default_retention {
                used.push(UsedDefault::Retention(retention.clone()));
            }
            if uses_default_cancel_grace(cancel_grace, *execution_mode) {
                used.push(UsedDefault::CancelGrace);
            }
        }
        DeclaredTaskPlacement::DatabaseStep => {
            if is_default_retry(&task.retry) {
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
    let queue_priority_is_default = version
        .wake_up_priority
        .is(i64::from(DEFAULT_QUEUE_PRIORITY));
    if queue_priority_is_default && is_default_queue(&definitions.queues, &version.wake_up_queue) {
        used.push(UsedDefault::Queue);
    }
    if version.retention == definitions.default_retention {
        used.push(UsedDefault::Retention(version.retention.clone()));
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
    use crate::broker::client_family::ClientFamily;
    use crate::check::declared::DeclaredNumber;
    use crate::check::static_tests::{clean_definitions, code_of};
    use crate::check::{check_definitions, DefinitionInputs};

    /// The declared form of the clean fixture: `t.a` (shared async) and
    /// `t.b` (isolated) on the default queue, with no retry and no grace,
    /// and two workflow versions on the default queue, all with the default
    /// retention of 7 days.
    fn clean_declared() -> DeclaredDefinitions {
        DeclaredDefinitions::widened_for_test(&clean_definitions())
    }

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

    #[test]
    fn a_definition_with_no_option_named_uses_every_default_that_it_has() {
        let listed = used_defaults(&clean_declared());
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
                    ],
                },
                DefinitionDefaults {
                    subject: task_subject("t.b"),
                    used: vec![
                        UsedDefault::Queue,
                        UsedDefault::Retry,
                        UsedDefault::Retention(days(7)),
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
    fn an_option_that_a_definition_names_with_another_value_is_no_default() {
        let mut declared = clean_declared();
        declared.queues.push(DeclaredQueue {
            name: "high".to_owned(),
            priority: DeclaredNumber::Whole(1),
            cap: DeclaredQueueCap::Unlimited,
        });
        let task = &mut declared.tasks[0];
        task.retry = DeclaredTaskRetry::RetryOn {
            codes: Vec::new(),
            max_attempts: DeclaredNumber::Whole(3),
            jitter_percent: DeclaredNumber::Whole(0),
            backoff: crate::check::declared::DeclaredBackoff::Fixed {
                intervals_micros: vec![DeclaredNumber::Whole(1_000_000)],
            },
        };
        if let DeclaredTaskPlacement::Queued {
            queue_name,
            cancel_grace,
            retention,
            ..
        } = &mut task.placement
        {
            *queue_name = "high".to_owned();
            *cancel_grace = DeclaredCancelGrace::Microseconds(DeclaredNumber::Whole(2_000_000));
            *retention = days(30);
        }
        let listed = used_defaults(&declared);
        assert_eq!(listed[0].subject, task_subject("t.b"));
    }

    #[test]
    fn a_value_equal_to_the_default_is_the_default() {
        let mut declared = clean_declared();
        if let DeclaredTaskPlacement::Queued { cancel_grace, .. } = &mut declared.tasks[1].placement
        {
            *cancel_grace = DeclaredCancelGrace::Microseconds(DeclaredNumber::Whole(
                i64::try_from(DEFAULT_CANCEL_GRACE_MICROS).expect("fits"),
            ));
        }
        let listed = used_defaults(&declared);
        assert_eq!(
            listed[1].used,
            vec![
                UsedDefault::Queue,
                UsedDefault::Retry,
                UsedDefault::Retention(days(7)),
                UsedDefault::CancelGrace,
            ]
        );
    }

    #[test]
    fn a_queue_with_the_default_name_and_another_priority_or_a_cap_is_not_the_default_queue() {
        let queue = |priority: i64, cap: DeclaredQueueCap| {
            vec![DeclaredQueue {
                name: DEFAULT_QUEUE_NAME.to_owned(),
                priority: DeclaredNumber::Whole(priority),
                cap,
            }]
        };
        let capped = DeclaredQueueCap::AtMost {
            limit: DeclaredNumber::Whole(5),
            stripes: crate::check::declared::DeclaredStripes::Default,
        };
        assert!(is_default_queue(&[], DEFAULT_QUEUE_NAME));
        assert!(is_default_queue(
            &queue(50, DeclaredQueueCap::Unlimited),
            DEFAULT_QUEUE_NAME
        ));
        assert!(!is_default_queue(
            &queue(10, DeclaredQueueCap::Unlimited),
            DEFAULT_QUEUE_NAME
        ));
        assert!(!is_default_queue(&queue(50, capped), DEFAULT_QUEUE_NAME));
        assert!(!is_default_queue(&[], "high"));
    }

    #[test]
    fn a_database_step_task_uses_only_the_default_retry() {
        let mut declared = clean_declared();
        declared.tasks[1].placement = DeclaredTaskPlacement::DatabaseStep;
        let listed = used_defaults(&declared);
        assert_eq!(listed[1].subject, task_subject("t.b"));
        assert_eq!(listed[1].used, vec![UsedDefault::Retry]);
    }

    #[test]
    fn a_workflow_version_names_its_queue_priority_and_retention() {
        let mut declared = clean_declared();
        declared.workflow_versions[0].wake_up_priority = DeclaredNumber::Whole(10);
        declared.workflow_versions[1].retention = DeclaredRetention::Forever;
        let listed = used_defaults(&declared);
        let of_versions: Vec<&DefinitionDefaults> = listed
            .iter()
            .filter(|entry| matches!(entry.subject, CheckSubject::WorkflowVersion { .. }))
            .collect();
        assert_eq!(of_versions.len(), 2);
        assert_eq!(of_versions[0].used, vec![UsedDefault::Retention(days(7))]);
        assert_eq!(of_versions[1].used, vec![UsedDefault::Queue]);
    }

    #[test]
    fn a_definition_that_uses_no_default_is_not_listed() {
        let mut declared = clean_declared();
        declared.default_retention = days(30);
        declared.tasks[1].retry = DeclaredTaskRetry::RetryOn {
            codes: Vec::new(),
            max_attempts: DeclaredNumber::Whole(2),
            jitter_percent: DeclaredNumber::Whole(0),
            backoff: crate::check::declared::DeclaredBackoff::Fixed {
                intervals_micros: vec![DeclaredNumber::Whole(1_000_000)],
            },
        };
        declared.queues.push(DeclaredQueue {
            name: DEFAULT_QUEUE_NAME.to_owned(),
            priority: DeclaredNumber::Whole(40),
            cap: DeclaredQueueCap::Unlimited,
        });
        let listed = used_defaults(&declared);
        assert!(listed
            .iter()
            .all(|entry| entry.subject != task_subject("t.b")));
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
        ];
        for (used, option, text) in cases {
            assert_eq!(used.option(), option);
            assert_eq!(used.value_text(), text);
        }
        let texts: Vec<&str> = DefaultedOption::ALL.map(DefaultedOption::as_text).to_vec();
        assert_eq!(texts, ["QUEUE", "RETRY", "RETENTION", "CANCEL_GRACE"]);
    }

    #[test]
    fn a_cancel_grace_with_a_part_below_a_second_prints_in_microseconds() {
        assert_eq!(cancel_grace_text(5_000_000), "5 s");
        assert_eq!(cancel_grace_text(1_500_000), "1500000 us");
    }

    #[test]
    fn check_definitions_gives_the_defaults_of_a_passed_check() {
        let narrow = clean_definitions();
        let code = code_of(&narrow);
        let declared = DeclaredDefinitions::widened_for_test(&narrow);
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
