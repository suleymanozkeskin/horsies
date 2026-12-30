//! The tests of `broker::registries` that use the layer core.

use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget, WorkflowForm,
};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationError, RegistrationRequest,
};
use perennial_core_store::test_support::registries::{
    empty_request, queued_task, simple_version, simple_workflow, uncapped_queue,
};

// ---------------------------------------------------------------------------
// The offline run-limit wait check and the registration check agree
// ---------------------------------------------------------------------------

/// One workflow version of an agreement case: its limit, its step targets and its observed targets.
struct AgreementVersion {
    workflow: &'static str,
    limit: Option<&'static str>,
    steps: Vec<WaitTarget>,
    observed: Vec<WaitTarget>,
}

/// A set of definitions that the offline check and the registration both judge.
struct AgreementCase {
    label: &'static str,
    /// Limit name and scope; every limit allows one open run.
    limits: Vec<(&'static str, RunLimitScope)>,
    /// Task name and its limit.
    tasks: Vec<(&'static str, Option<&'static str>)>,
    versions: Vec<AgreementVersion>,
}

fn limit_binding(case: &AgreementCase, name: &'static str) -> RunLimitBinding {
    let scope = case
        .limits
        .iter()
        .find(|(limit, _)| *limit == name)
        .map(|(_, scope)| *scope)
        .expect("a binding names a limit of the case");
    RunLimitBinding {
        limit_name: name.to_owned(),
        scope,
    }
}

fn agreement_request(case: &AgreementCase) -> RegistrationRequest {
    let mut request = empty_request(case.label);
    request.queues.push(uncapped_queue("default", 50));
    for (name, scope) in &case.limits {
        request.run_limits.push(RunLimitDeclaration {
            name: (*name).to_owned(),
            initial_max_open: 5,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: *scope,
        });
    }
    for (name, limit) in &case.tasks {
        let mut task = queued_task(name, "default", ExecutionMode::Isolated);
        task.set_run_limit(limit.map(|limit| limit_binding(case, limit)));
        request.tasks.push(task);
    }
    for version in &case.versions {
        request.workflows.push(simple_workflow(
            version.workflow,
            WorkflowForm::DurableFunction,
        ));
        let mut declared = simple_version(version.workflow, 1, "default", ExecutionMode::Isolated);
        declared.run_limit = version.limit.map(|limit| limit_binding(case, limit));
        declared.step_definitions = version.steps.clone();
        declared
            .observed_definitions_mut()
            .extend(version.observed.clone());
        request.workflow_versions.push(declared);
    }
    request
}

fn offline_definitions(
    request: &RegistrationRequest,
) -> perennial_core_model::core::declarations::AppDefinitions {
    perennial_core_model::core::declarations::AppDefinitions {
        queues: Vec::new(),
        retention_classes: request.retention_classes.clone(),
        error_codes: request.error_codes.clone(),
        run_limits: request.run_limits.clone(),
        tasks: request.tasks.clone(),
        workflows: request.workflows.clone(),
        workflow_versions: request.workflow_versions.clone(),
        code_schedules: request.code_schedules.clone(),
        cluster_settings: request.cluster_settings.clone(),
    }
}

/// The `(held, waited for)` pairs that a registration names in its refusal.
fn refused_pairs(cycle: &str) -> std::collections::BTreeSet<(String, String)> {
    cycle
        .split("; ")
        .map(|pair| {
            let (held, waited) = pair
                .split_once(" -> ")
                .expect("the refusal text lists `a -> b` pairs");
            (held.to_owned(), waited.to_owned())
        })
        .collect()
}

fn wf(name: &'static str) -> WaitTarget {
    WaitTarget::Workflow(name.to_owned())
}

fn tk(name: &'static str) -> WaitTarget {
    WaitTarget::Task(name.to_owned())
}

fn agreement_cases() -> Vec<AgreementCase> {
    use perennial_core_model::core::declarations::RunLimitScope::{CreatingRun, WholeLimit};
    vec![
        AgreementCase {
            label: "no-limits",
            limits: vec![],
            tasks: vec![("t.none", None)],
            versions: vec![AgreementVersion {
                workflow: "w.none",
                limit: None,
                steps: vec![tk("t.none")],
                observed: vec![],
            }],
        },
        AgreementCase {
            label: "direct",
            limits: vec![("l.direct", WholeLimit)],
            tasks: vec![("t.direct", Some("l.direct"))],
            versions: vec![AgreementVersion {
                workflow: "w.direct",
                limit: Some("l.direct"),
                steps: vec![tk("t.direct")],
                observed: vec![],
            }],
        },
        AgreementCase {
            label: "through-a-limited-workflow",
            limits: vec![("l.one", WholeLimit), ("l.two", WholeLimit)],
            tasks: vec![("t.one", Some("l.one"))],
            versions: vec![
                AgreementVersion {
                    workflow: "w.one",
                    limit: Some("l.one"),
                    steps: vec![wf("w.two")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.two",
                    limit: Some("l.two"),
                    steps: vec![tk("t.one")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "through-an-unlimited-workflow",
            limits: vec![("l.through", WholeLimit)],
            tasks: vec![("t.through", Some("l.through"))],
            versions: vec![
                AgreementVersion {
                    workflow: "w.holder",
                    limit: Some("l.through"),
                    steps: vec![wf("w.middle")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.middle",
                    limit: None,
                    steps: vec![tk("t.through")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "unlimited-parent-limited-child",
            limits: vec![("l.child", WholeLimit)],
            tasks: vec![("t.child", None)],
            versions: vec![
                AgreementVersion {
                    workflow: "w.parent",
                    limit: None,
                    steps: vec![wf("w.child")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.child",
                    limit: Some("l.child"),
                    steps: vec![tk("t.child")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "limited-child-waits-for-its-unlimited-parent",
            limits: vec![("l.back", WholeLimit)],
            tasks: vec![],
            versions: vec![
                AgreementVersion {
                    workflow: "w.top",
                    limit: None,
                    steps: vec![wf("w.under")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.under",
                    limit: Some("l.back"),
                    steps: vec![wf("w.top")],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "tree-safe-self-child",
            limits: vec![("l.tree", CreatingRun)],
            tasks: vec![],
            versions: vec![AgreementVersion {
                workflow: "w.tree",
                limit: Some("l.tree"),
                steps: vec![wf("w.tree")],
                observed: vec![],
            }],
        },
        AgreementCase {
            label: "observed-self-child",
            limits: vec![("l.seen", CreatingRun)],
            tasks: vec![],
            versions: vec![AgreementVersion {
                workflow: "w.seen",
                limit: Some("l.seen"),
                steps: vec![],
                observed: vec![wf("w.seen")],
            }],
        },
        AgreementCase {
            label: "whole-limit-parent-of-creating-run-child",
            limits: vec![("l.outer", WholeLimit), ("l.inner", CreatingRun)],
            tasks: vec![],
            versions: vec![
                AgreementVersion {
                    workflow: "w.outer",
                    limit: Some("l.outer"),
                    steps: vec![wf("w.inner")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.inner",
                    limit: Some("l.inner"),
                    steps: vec![],
                    observed: vec![],
                },
            ],
        },
        AgreementCase {
            label: "creating-run-child-waits-for-whole-limit-parent",
            limits: vec![("l.up", WholeLimit), ("l.down", CreatingRun)],
            tasks: vec![],
            versions: vec![
                AgreementVersion {
                    workflow: "w.up",
                    limit: Some("l.up"),
                    steps: vec![wf("w.down")],
                    observed: vec![],
                },
                AgreementVersion {
                    workflow: "w.down",
                    limit: Some("l.down"),
                    steps: vec![wf("w.up")],
                    observed: vec![],
                },
            ],
        },
    ]
}

#[tokio::test]
async fn offline_wait_cycle_check_and_registration_name_the_same_limit_pairs_for_every_case() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut refused = 0_usize;
    let mut accepted = 0_usize;
    for case in agreement_cases() {
        let request = agreement_request(&case);
        let offline = crate::check::rules::closing_limit_edges(
            &perennial_core_model::check_words::declared::DeclaredDefinitions::widened_for_test(
                &offline_definitions(&request),
            ),
        );
        let registered = register_worker(&mut client, &request).await;
        match registered {
            Ok(_) => {
                accepted += 1;
                assert!(
                    offline.is_empty(),
                    "case {}: registration accepted, the offline check named {offline:?}",
                    case.label
                );
            }
            Err(RegistrationError::RunLimitWaitCycle { cycle }) => {
                refused += 1;
                assert_eq!(
                    offline,
                    refused_pairs(&cycle),
                    "case {}: the pairs of the offline check and of the registration differ",
                    case.label
                );
            }
            Err(other) => panic!("case {}: unexpected refusal {other:?}", case.label),
        }
    }
    assert_eq!(
        (accepted, refused),
        (4, 6),
        "the cases must cover both answers"
    );
    db.drop().await;
}
