use super::*;
use crate::broker::registries::{
    ClusterSettingsDeclaration, ExecutionMode, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, SignalDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody,
};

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
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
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
            segment_limit: crate::broker::registries::TEST_DURABLE_SEGMENT_STEPS,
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

fn worker(name: &str, definitions: &AppDefinitions) -> ServedApp {
    ServedApp::Worker {
        worker_name: name.to_owned(),
        definitions: DefinitionsDigest::of(definitions),
    }
}

#[test]
fn the_order_of_the_declarations_does_not_change_the_digest() {
    let mut second = definitions().tasks.remove(0);
    second.name = "app.tasks.second".to_owned();
    let mut one = app_of(&["a", "b"], &["paid", "sent"]);
    one.tasks.push(second.clone());
    let mut other = app_of(&["b", "a"], &["sent", "paid"]);
    other.tasks.insert(0, second);
    assert_eq!(DefinitionsDigest::of(&one), DefinitionsDigest::of(&other));
}

#[test]
fn each_change_of_what_a_child_runs_changes_the_digest() {
    let app = || app_of(&["a"], &["paid"]);
    let mut renamed = app();
    renamed.tasks[0].name = "app.tasks.other".to_owned();
    let mut options = app();
    options.tasks[0].options = TaskOptionsSpec::from_encoded(b"{\"timeout\":1}".to_vec());
    let mut placed = app();
    placed.tasks[0].placement = TaskPlacement::DatabaseStep;
    let mut no_workflow = app();
    no_workflow.workflows.clear();
    let mut version = app();
    version.workflow_versions[0].version = 2;
    let observed = app_of(&["b"], &["paid"]);
    let signals = app_of(&["a"], &["paid", "sent"]);
    for changed in [
        renamed,
        options,
        placed,
        no_workflow,
        version,
        observed,
        signals,
    ] {
        assert_ne!(
            DefinitionsDigest::of(&app()),
            DefinitionsDigest::of(&changed),
            "{changed:?}"
        );
    }
}

/// A schedule can hold a set of weekdays or an input that a program makes at
/// each start, and no child reads one.
#[test]
fn the_parts_that_only_the_worker_process_reads_are_not_in_the_digest() {
    let mut other = definitions();
    other.retention_classes.clear();
    other.error_codes.push("OWN_CODE".to_owned());
    other.cluster_settings.worker_snapshot_days += 1;
    assert_eq!(
        DefinitionsDigest::of(&definitions()),
        DefinitionsDigest::of(&other)
    );
}

#[test]
fn a_digest_reads_back_from_its_hexadecimal_digits() {
    let digest = DefinitionsDigest::of(&definitions());
    let text = digest.to_hex();
    assert_eq!(text.len(), 64);
    assert_eq!(DefinitionsDigest::of_hex(&text), Some(digest));
    let above_ascii = "é".repeat(32);
    for other in [
        "",
        &text[1..],
        &text.replace(char::is_numeric, "G"),
        &above_ascii,
    ] {
        assert_eq!(DefinitionsDigest::of_hex(other), None, "{other:?}");
    }
}

#[test]
fn the_same_worker_with_the_same_definitions_is_served() {
    let app = definitions();
    assert_eq!(
        served_app_refusal(&worker("main", &app), &worker("main", &app)),
        Ok(())
    );
    assert_eq!(
        served_app_refusal(&ServedApp::NoWorkerOfClient, &ServedApp::NoWorkerOfClient),
        Ok(())
    );
}

#[test]
fn another_worker_name_other_definitions_and_no_worker_are_refused_with_both_sides() {
    let app = definitions();
    let mut newer = definitions();
    newer.tasks[0].name = "app.tasks.other".to_owned();
    let of_worker = worker("orders", &app);
    for of_child in [
        worker("invoices", &app),
        worker("orders", &newer),
        ServedApp::NoWorkerOfClient,
    ] {
        let refused = served_app_refusal(&of_worker, &of_child).expect_err("another app");
        let text = refused.to_string();
        assert!(text.contains(&of_worker.to_string()), "{text}");
        assert!(text.contains(&of_child.to_string()), "{text}");
    }
}
