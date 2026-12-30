//! The schedule set of a build against the set that a live worker registered,
//! on PostgreSQL: each way in which a schedule differs, and each case with
//! nothing to compare.

use super::*;
use crate::check::{CheckProblemCode, CheckSeverity};
use crate::live_check::findings::ScheduleSetDifferences;
use perennial_core_model::core::declarations::{CodeSchedules, ScheduleSetDeclaration};

/// The task and the workflow of [`own_registry`] that the schedules target.
const TARGET_TASK: &str = "t.live";
const TARGET_WORKFLOW: &str = "wf.live";

/// The build of a service whose set is `set` with `schedules`.
fn build(set: &str, schedules: Vec<CodeScheduleDeclaration>) -> RegistrationRequest {
    let mut request = own_registry();
    request.code_schedules = CodeSchedules::Set(ScheduleSetDeclaration {
        name: set.to_owned(),
        schedules,
    });
    request
}

fn of_task(name: &str) -> CodeScheduleDeclaration {
    code_schedule(name, task_retention())
}

fn of_workflow(name: &str, version: i16) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        target: ScheduleTargetSpec::Workflow {
            workflow_name: TARGET_WORKFLOW.to_owned(),
            version,
            retention: RetentionKind::Forever,
        },
        ..of_task(name)
    }
}

/// Registers a worker of `request` and gives its id.
async fn register_live(harness: &GraphTestHarness, request: &RegistrationRequest) -> i32 {
    let mut client = perennial_core_store::test_support::connect(harness.db.url()).await;
    register_worker(&mut client, request)
        .await
        .expect("the registration succeeds")
        .worker_id
}

/// The findings of the live check of `request` about schedules.
async fn schedule_findings_of(
    harness: &GraphTestHarness,
    request: &RegistrationRequest,
) -> Vec<LiveFinding> {
    let config = config_of(harness.db.url());
    run(harness, request, &config, None, &[])
        .await
        .into_iter()
        .filter(|finding| matches!(finding, LiveFinding::WorkersDisagreeOnSchedules { .. }))
        .collect()
}

#[tokio::test]
async fn a_live_worker_with_another_list_of_the_set_is_workers_disagree_on_schedules() {
    let harness = GraphTestHarness::default_harness().await;
    let mut changed = of_task("changed");
    changed.catch_up = 5;
    let live = build("billing", vec![of_task("changed"), of_task("gone")]);
    let worker = register_live(&harness, &live).await;
    let this_build = build("billing", vec![changed, of_task("added")]);

    let found = schedule_findings_of(&harness, &this_build).await;

    let [finding] = found.as_slice() else {
        panic!("one finding for the set: {found:?}");
    };
    assert!(
        matches!(
            finding,
            LiveFinding::WorkersDisagreeOnSchedules { schedule_set, differences, registered_by }
                if schedule_set == "billing"
                    && *registered_by == worker
                    && *differences == ScheduleSetDifferences {
                        only_registered: vec!["gone".to_owned()],
                        only_declared: vec!["added".to_owned()],
                        other_definition: vec!["changed".to_owned()],
                    }
        ),
        "{finding:?}"
    );
    let problem = super::super::live_problems_of(finding, &super::super::LiveSites::empty());
    assert_eq!(problem.code, CheckProblemCode::WorkersDisagreeOnSchedules);
    assert_eq!(problem.severity, CheckSeverity::Finding);
    assert_eq!(problem.subject.as_str(), "billing");
    assert_eq!(
        problem.detail.as_str(),
        format!(
            "live worker {worker} registered other schedules of the set: only that worker lists \
             gone; only this build lists added; both list with another definition changed"
        )
    );
    harness.teardown().await;
}

/// No finding: the same list, a set that no worker registered, no set, and the
/// list of a worker that stopped.
#[tokio::test]
async fn a_set_with_no_live_worker_that_disagrees_gives_no_finding() {
    let harness = GraphTestHarness::default_harness().await;
    let live = build("billing", vec![of_task("daily"), of_workflow("weekly", 1)]);
    let worker = register_live(&harness, &live).await;
    let mut no_set = live.clone();
    no_set.code_schedules = CodeSchedules::NoSet;
    let of_another_service = build("reports", vec![of_task("monthly")]);
    for (case, request) in [
        ("the same list", &live),
        ("another set", &of_another_service),
        ("no set", &no_set),
    ] {
        let found = schedule_findings_of(&harness, request).await;
        assert!(found.is_empty(), "{case}: {found:?}");
    }

    let emptied = build("billing", Vec::new());
    assert_eq!(schedule_findings_of(&harness, &emptied).await.len(), 1);
    let client = perennial_core_store::test_support::connect(harness.db.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = perennial.perennial_now() \
             WHERE worker_id = $1",
            &[&worker],
        )
        .await
        .expect("stop the worker");
    let found = schedule_findings_of(&harness, &emptied).await;
    assert!(found.is_empty(), "a worker that stopped: {found:?}");
    harness.teardown().await;
}

/// A live worker with an empty set disagrees with a build that lists a
/// schedule, and agrees with a build that lists none.
#[tokio::test]
async fn an_empty_set_of_a_live_worker_is_compared() {
    let harness = GraphTestHarness::default_harness().await;
    let empty = build("billing", Vec::new());
    let _worker = register_live(&harness, &empty).await;

    let same = schedule_findings_of(&harness, &empty).await;
    let found = schedule_findings_of(&harness, &build("billing", vec![of_task("daily")])).await;

    assert!(same.is_empty(), "{same:?}");
    assert!(
        matches!(
            found.as_slice(),
            [LiveFinding::WorkersDisagreeOnSchedules { differences, .. }]
                if differences.only_declared == ["daily"]
                    && differences.only_registered.is_empty()
                    && differences.other_definition.is_empty()
        ),
        "{found:?}"
    );
    harness.teardown().await;
}

/// The target of a task schedule with other fire options.
fn task_target(
    task_name: &str,
    priority: Option<i16>,
    deadline_after: Option<Duration>,
    retention: RetentionKind,
) -> ScheduleTargetSpec {
    ScheduleTargetSpec::Task {
        task_name: task_name.to_owned(),
        priority,
        deadline_after,
        retention,
    }
}

/// The schedule `daily` of the live worker with one fact changed: each change
/// names the fact.
fn changes_of_one_fact() -> Vec<(&'static str, CodeScheduleDeclaration)> {
    let daily = || of_task("daily");
    let with_target = |target: ScheduleTargetSpec| CodeScheduleDeclaration { target, ..daily() };
    let forever = RetentionKind::Forever;
    vec![
        (
            "pattern",
            CodeScheduleDeclaration {
                pattern: perennial_core_model::core::SchedulePattern::Interval(
                    perennial_core_model::core::IntervalSchedule {
                        every: Duration::from_secs(61),
                    },
                ),
                ..daily()
            },
        ),
        (
            "time zone",
            CodeScheduleDeclaration {
                time_zone: "Europe/Istanbul".to_owned(),
                ..daily()
            },
        ),
        (
            "catch-up",
            CodeScheduleDeclaration {
                catch_up: 2,
                ..daily()
            },
        ),
        (
            "input",
            CodeScheduleDeclaration {
                input: b"{\"x\":1}".to_vec(),
                ..daily()
            },
        ),
        (
            "task",
            with_target(task_target("t.live2", None, None, forever)),
        ),
        (
            "priority",
            with_target(task_target(TARGET_TASK, Some(7), None, forever)),
        ),
        (
            "deadline",
            with_target(task_target(
                TARGET_TASK,
                None,
                Some(Duration::from_secs(5)),
                forever,
            )),
        ),
        (
            "retention",
            with_target(task_target(
                TARGET_TASK,
                None,
                None,
                RetentionKind::Period { days: 14 },
            )),
        ),
        ("kind of target", of_workflow("daily", 1)),
    ]
}

#[tokio::test]
async fn each_fact_of_a_schedule_that_differs_is_another_definition() {
    let harness = GraphTestHarness::default_harness().await;
    let live = build("billing", vec![of_task("daily"), of_workflow("weekly", 1)]);
    let _worker = register_live(&harness, &live).await;
    let mut cases: Vec<(&str, &str, RegistrationRequest)> = changes_of_one_fact()
        .into_iter()
        .map(|(fact, daily)| {
            let schedules = vec![daily, of_workflow("weekly", 1)];
            (fact, "daily", build("billing", schedules))
        })
        .collect();
    let next_version = vec![of_task("daily"), of_workflow("weekly", 2)];
    cases.push(("workflow version", "weekly", build("billing", next_version)));
    for (fact, schedule, request) in &cases {
        let found = schedule_findings_of(&harness, request).await;
        assert!(
            matches!(
                found.as_slice(),
                [LiveFinding::WorkersDisagreeOnSchedules { differences, .. }]
                    if differences.other_definition == [*schedule]
                        && differences.only_registered.is_empty()
                        && differences.only_declared.is_empty()
            ),
            "{fact}: {found:?}"
        );
    }
    harness.teardown().await;
}
