use super::*;
use crate::core::declarations::{
    ClusterSettingsDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind,
    SignalDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody,
};
use crate::core::task::execution::ExecutionMode;

/// The definitions of an app of one isolated task.
fn definitions() -> AppDefinitions {
    AppDefinitions {
        queues: Vec::new(),
        retention_classes: vec![RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 14 },
        }],
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: vec![TaskDeclaration {
            name: "app.tasks.echo".to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "default".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
            published_value_names: Vec::new(),
        }],
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: crate::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: crate::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// The definitions of an app with the queued task `work` and one durable
/// function whose body names the runs `observed`.
fn app_of(observed: &[&str], signals: &[&str]) -> AppDefinitions {
    let mut app = definitions();
    app.workflows.push(WorkflowDeclaration {
        name: "order".to_owned(),
        form: WorkflowForm::DurableFunction,
        signals: signals
            .iter()
            .map(|name| SignalDeclaration {
                name: (*name).to_owned(),
                buffer_limit: 1_000,
                match_key_rule: crate::core::keys::MatchKeyRule::NotTaken,
            })
            .collect(),
        published_value_names: Vec::new(),
    });
    app.workflow_versions.push(WorkflowVersionDeclaration {
        workflow_name: "order".to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        body: WorkflowVersionBody::DurableFunction {
            segment_limit: crate::core::declarations::TEST_DURABLE_SEGMENT_STEPS,
            observed_definitions: observed
                .iter()
                .map(|name| WaitTarget::Task((*name).to_owned()))
                .collect(),
            sent_definitions: Vec::new(),
        },
        run_hooks: Vec::new(),
        step_definitions: Vec::new(),
        signals: signals.iter().map(|name| (*name).to_owned()).collect(),
        retention: None,
    });
    app
}

fn of_client(definitions: &AppDefinitions) -> ServedApp {
    ServedApp::OfClient(Arc::new(ServedDefinitions::of(definitions)))
}

/// The text of the refusal of a child of `of_child` under a worker of
/// `of_worker`; none when the child serves.
fn refusal_text(of_worker: &AppDefinitions, of_child: &AppDefinitions) -> Option<String> {
    served_app_refusal(&of_client(of_worker), &of_client(of_child))
        .err()
        .map(|refused| refused.to_string())
}

/// The options that a client stores for a task with the timeout `timeout` and
/// the retry codes `codes`.
fn stored(timeout: u64, codes: &str) -> TaskOptionsSpec {
    TaskOptionsSpec::from_encoded(
        format!(
            r#"{{"retry_policy":{{"max_retries":1,"retry_for":[{codes}]}},"good_until":null,"timeout_micros":{timeout},"execution":"ISOLATED","cancel_grace_micros":null}}"#
        )
        .into_bytes(),
    )
}

fn schedule(name: &str, task_name: &str, input: &[u8]) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: name.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: task_name.to_owned(),
            priority: None,
            deadline_after: None,
            retention: RetentionKind::Period { days: 14 },
        },
        pattern: crate::core::SchedulePattern::Interval(crate::core::IntervalSchedule {
            every: std::time::Duration::from_secs(300),
        }),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input: input.to_vec(),
    }
}

/// The order of a set can differ in each process of one program.
#[test]
fn the_order_of_the_declarations_and_of_their_members_does_not_count() {
    let mut second = definitions().tasks.remove(0);
    second.name = "app.tasks.second".to_owned();
    let mut one = app_of(&["a", "b"], &["paid", "sent"]);
    one.tasks.push(second.clone());
    one.tasks[0].options = stored(5, r#""TASK_TIMEOUT","TASK_STUCK""#);
    let mut other = app_of(&["b", "a"], &["sent", "paid"]);
    other.tasks[0].options = stored(5, r#""TASK_STUCK","TASK_TIMEOUT""#);
    other.tasks.insert(0, second);
    assert_eq!(refusal_text(&one, &other), None);
}

/// A changed field is named with its definition: the text says which value a
/// program makes again at each start.
#[test]
fn a_refusal_names_the_definition_and_the_field_that_differ() {
    type Change = fn(&mut AppDefinitions);
    let changes: [(Change, &str); 8] = [
        (
            |app| app.tasks[0].options = stored(9, ""),
            "the task \"app.tasks.echo\" differs in its timeout",
        ),
        (
            |app| app.tasks[0].options = stored(5, r#""TASK_STUCK""#),
            "the task \"app.tasks.echo\" differs in its retry policy",
        ),
        (
            |app| app.tasks[0].published_value_names.push("pid-7".to_owned()),
            "the task \"app.tasks.echo\" differs in its published values",
        ),
        (
            |app| app.tasks[0].placement = TaskPlacement::DatabaseStep,
            "the task \"app.tasks.echo\" differs in its placement",
        ),
        (
            |app| app.workflow_versions[0].wake_up_queue = "other".to_owned(),
            "version 1 of the workflow \"order\" differs in its queue",
        ),
        (
            |app| {
                app.workflow_versions[0].run_deadline =
                    WorkflowRunDeadline::AfterDue(std::time::Duration::from_secs(7));
            },
            "version 1 of the workflow \"order\" differs in its deadline",
        ),
        (
            |app| app.workflows[0].signals.clear(),
            "the workflow \"order\" differs in its signals",
        ),
        (
            |app| app.code_schedules.listed_mut()[0] = schedule("nightly", "app.tasks.other", b"1"),
            "the schedule \"nightly\" differs in its target",
        ),
    ];
    let app = || {
        let mut app = app_of(&["a"], &["paid"]);
        app.tasks[0].options = stored(5, "");
        app.code_schedules
            .listed_mut()
            .push(schedule("nightly", "app.tasks.echo", b"1"));
        app
    };
    for (change, named) in changes {
        let mut changed = app();
        change(&mut changed);
        let text = refusal_text(&app(), &changed).expect(named);
        assert!(text.contains(named), "{text}");
        assert!(text.contains("the process id"), "{text}");
    }
}

#[test]
fn a_definition_of_one_side_only_is_named_with_the_side_that_lacks_it() {
    let mut renamed = definitions();
    renamed.tasks[0].name = "app.tasks.pid_7".to_owned();
    let text = refusal_text(&definitions(), &renamed).expect("another task");
    assert!(
        text.contains("the task \"app.tasks.echo\" is not in the child; the task \"app.tasks.pid_7\" is not in the worker process"),
        "{text}"
    );
    let mut version = app_of(&[], &[]);
    version.workflow_versions[0].version = 2;
    let text = refusal_text(&app_of(&[], &[]), &version).expect("another version");
    assert!(
        text.contains("version 1 of the workflow \"order\" is not in the child"),
        "{text}"
    );
}

#[test]
fn a_refusal_names_the_first_differences_and_counts_the_others() {
    let mut more = definitions();
    for index in 0..NAMED_DIFFERENCES + 2 {
        let mut task = more.tasks[0].clone();
        task.name = format!("app.tasks.new_{index}");
        more.tasks.push(task);
    }
    let text = refusal_text(&definitions(), &more).expect("new tasks");
    assert!(
        text.contains("new_4\" is not in the worker process; and 2 more."),
        "{text}"
    );
    assert!(!text.contains("new_5"), "{text}");
}

/// Each stored member of the options of a task is compared, or says nothing
/// more than another field.
#[test]
fn no_member_of_the_stored_options_is_unknown_to_the_comparison() {
    let options = crate::core::task::options::TaskOptions {
        task_name: "app.tasks.echo".to_owned(),
        queue: None,
        good_until: None,
        retry_for: None,
        retry_policy: None,
        timeout_micros: Some(5),
        execution: ExecutionMode::Isolated,
        cancel_grace_micros: None,
        output_limit: crate::core::task::TaskOutputLimit::NotDeclared,
    };
    let stored: serde_json::Value =
        serde_json::from_str(&options.stored_options_text()).expect("the stored form is JSON");
    let mut members: Vec<&String> = stored.as_object().expect("an object").keys().collect();
    members.sort_unstable();
    assert_eq!(
        members,
        [
            "cancel_grace_micros",
            // The placement of the task has the execution mode too.
            "execution",
            // Always null in the options of a definition.
            "good_until",
            "retry_policy",
            "timeout_micros",
        ]
    );
}

/// Only the worker process reads these parts, and a program can make them again
/// at each start.
#[test]
fn the_settings_of_the_app_and_the_input_of_a_schedule_do_not_count() {
    let mut app = definitions();
    app.code_schedules
        .listed_mut()
        .push(schedule("nightly", "app.tasks.echo", b"1"));
    let mut other = definitions();
    other
        .code_schedules
        .listed_mut()
        .push(schedule("nightly", "app.tasks.echo", b"2"));
    other.retention_classes.clear();
    other.error_codes.push("OWN_CODE".to_owned());
    other.cluster_settings.worker_snapshot_days += 1;
    assert_eq!(refusal_text(&app, &other), None);
}

#[test]
fn a_client_on_one_side_only_is_refused() {
    let client = of_client(&definitions());
    assert_eq!(
        served_app_refusal(&ServedApp::NoClient, &ServedApp::NoClient),
        Ok(())
    );
    assert_eq!(
        served_app_refusal(&client, &ServedApp::NoClient),
        Err(AnotherAppServed::ChildServesNoClient)
    );
    assert_eq!(
        served_app_refusal(&ServedApp::NoClient, &client),
        Err(AnotherAppServed::WorkerServesNoClient)
    );
}

#[test]
fn a_field_digest_reads_back_from_its_hexadecimal_digits() {
    let digest = FieldDigest::of(&"a value");
    let text = digest.to_hex();
    assert_eq!(text.len(), 16);
    assert_eq!(FieldDigest::of_hex(&text), Some(digest));
    let not_ascii = "é".repeat(8);
    for other in [
        "",
        &text[1..],
        "+123456789abcdef",
        "ABCDEF0123456789",
        &not_ascii,
    ] {
        assert_eq!(FieldDigest::of_hex(other), None, "{other:?}");
    }
}

#[test]
fn each_field_reads_back_from_its_name() {
    for field in DefinitionField::ALL {
        assert_eq!(DefinitionField::of_text(field.as_str()), Some(field));
    }
    assert_eq!(DefinitionField::of_text("worker_name"), None);
}
