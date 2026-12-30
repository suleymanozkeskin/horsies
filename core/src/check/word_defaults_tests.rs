//! The defaults that a check lists for an app.

use crate::check::client::{check_definitions, DefinitionInputs};
use crate::check::static_tests::{clean_definitions, code_of};
use perennial_core_model::check_words::client_problem::CheckSubject;
use perennial_core_model::check_words::declared::{
    DeclaredCancelGrace, DeclaredDefinitions, DeclaredNumber, DeclaredOnStopRequest,
    DeclaredOutputLimit, DeclaredRetention, DeclaredTaskPlacement, DeclaredTaskRetry,
};
use perennial_core_model::check_words::defaults::{
    effective_cancel_grace, used_defaults, DefinitionDefaults, UsedDefault,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::options::DEFAULT_CANCEL_GRACE_MICROS;
use perennial_core_model::core::task::output_limit::DEFAULT_OUTPUT_LIMIT_BYTES;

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
