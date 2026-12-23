//! The findings of the static check of the Rust client: what `horsies::check` lists without failing, and what a
//! refusal lists beside its problems.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::*;

const UNUSED_DB: &str = "postgresql://postgres@127.0.0.1:55433/unused_offline_check";
const Q_DEFAULT: Queue = Queue::new("default", 10);

/// A durable function whose body facts say that the scan stopped at its depth bound. It declares its possible
/// target in `waits_on`, as a body that the check cannot read must.
struct CutShortDurable;
impl DurableFunction for CutShortDurable {
    const NAME: &'static str = "cut_short_durable";
    const VERSION: u16 = 3;
    const BODY_FACTS: BodyFacts =
        BodyFacts::written_by_workflow_attribute_cut_short(&[], &[], &[], &[], 128);
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(60)),
        )
        .queue(Q_DEFAULT)
        .retention(Retention::days(7))
        .waits_on(WorkTask::definition())
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct WorkTask;
#[horsies::task]
impl Task for WorkTask {
    const NAME: &'static str = "work_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// A graph whose builder facts say that the scan stopped at its depth bound.
struct CutShortGraph;
impl Graph for CutShortGraph {
    const NAME: &'static str = "cut_short_graph";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts =
        BodyFacts::written_by_workflow_attribute_cut_short(&[], &[], &[], &[], 128);
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let n = g.task("work", WorkTask::call(()));
        g.end(&n, AllOf::new().completed(&n))
    }
}

fn finding_of(passed: &CheckPassed) -> Vec<(CheckProblemCode, CheckSeverity, &str)> {
    passed
        .findings
        .iter()
        .map(|finding| {
            (
                finding.code,
                finding.severity,
                finding.subject.text.as_str(),
            )
        })
        .collect()
}

#[test]
fn a_durable_body_that_the_scan_could_not_read_to_its_end_is_a_finding_and_not_a_failure() {
    let passed = horsies::check(
        &Definitions::new()
            .task::<WorkTask>()
            .durable_function::<CutShortDurable>(),
    )
    .expect("a finding does not fail the check");
    assert_eq!(
        finding_of(&passed),
        [(
            CheckProblemCode::BodyScanBoundReached,
            CheckSeverity::Finding,
            "workflow cut_short_durable version 3"
        )]
    );
    assert!(passed.findings[0].detail.contains("deeper than 128"));
}

#[test]
fn a_graph_builder_that_the_scan_could_not_read_to_its_end_is_a_finding_and_not_a_failure() {
    let passed = horsies::check(
        &Definitions::new()
            .task::<WorkTask>()
            .graph::<CutShortGraph>(),
    )
    .expect("a finding does not fail the check");
    assert_eq!(
        finding_of(&passed),
        [(
            CheckProblemCode::BodyScanBoundReached,
            CheckSeverity::Finding,
            "workflow cut_short_graph version 1"
        )]
    );
    assert_eq!(passed.builders_run, 1);
}

#[test]
fn a_refusal_lists_the_findings_beside_its_problems() {
    let refused_schedule = Schedule::new(
        "refused",
        WorkTask::call(()),
        SchedulePattern::daily(99, 0),
        Tz::UTC,
        1,
    );
    let invalid = horsies::check(
        &Definitions::new()
            .task::<WorkTask>()
            .durable_function::<CutShortDurable>()
            .schedules(ScheduleSet::new("test").schedule(refused_schedule)),
    )
    .expect_err("a schedule that makes no pattern is refused");
    let listed: Vec<(CheckProblemCode, CheckSeverity)> = invalid
        .problems
        .iter()
        .map(|problem| (problem.code, problem.severity))
        .collect();
    assert!(
        listed.contains(&(CheckProblemCode::ValueOutOfBound, CheckSeverity::Problem)),
        "{listed:?}"
    );
    assert!(
        listed.contains(&(
            CheckProblemCode::BodyScanBoundReached,
            CheckSeverity::Finding
        )),
        "{listed:?}"
    );
}

#[test]
fn a_body_that_the_scan_could_not_read_to_its_end_does_not_stop_create() {
    let definitions = Definitions::new()
        .task::<WorkTask>()
        .durable_function::<CutShortDurable>();
    let created = Client::create(definitions, Config::new(Database::new(UNUSED_DB)));
    assert!(created.is_ok(), "{:?}", created.err());
}
