//! The findings of the static check of the Rust client: what `perennial::check` lists without failing, and what a
//! refusal lists beside its problems.

use std::time::Duration;

use chrono_tz::Tz;
use perennial::*;

const UNUSED_DB: &str = "postgresql://postgres@127.0.0.1:55433/unused_offline_check";
const Q_DEFAULT: Queue = Queue::new("default", 10);

/// A durable function whose body facts say that the scan stopped at its depth bound. It declares its possible
/// target in `.other_target`, as a body that the check cannot read must.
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
        .other_target(WorkTask::definition())
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct WorkTask;
#[perennial::task]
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

/// A graph whose builder facts say that the scan stopped at its depth bound. It declares its possible target in
/// `.other_target`, as a builder that the check cannot read must.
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
            .other_target(WorkTask::definition())
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let n = g.task("work", WorkTask::node_call(()));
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
    let passed = perennial::check(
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
    let passed = perennial::check(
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
    let invalid = perennial::check(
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

/// An isolated task whose body is `$body` with the attempt `$attempt`. `$body` is a `tt`: the attribute reads its tokens.
macro_rules! isolated_task {
    ($struct:ident, $name:literal, $on_stop_request:expr, |$attempt:ident| $body:tt) => {
        struct $struct;
        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = ();
            type Output = ();
            type Error = NoError;
            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
                    .on_stop_request($on_stop_request)
            }
            async fn run($attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
                $body
                Ok(())
            }
        }
    };
}

fn number_of(attempt: &Attempt) -> u32 {
    u32::from(attempt.number() > 1)
}

isolated_task!(
    NeverAsks,
    "never_asks",
    OnStopRequest::LeaveToBody,
    |attempt| {
        let _number = attempt.number();
    }
);
isolated_task!(
    GivesItAway,
    "gives_it_away",
    OnStopRequest::LeaveToBody,
    |attempt| {
        let _number = number_of(&attempt);
    }
);
isolated_task!(Asks, "asks", OnStopRequest::LeaveToBody, |attempt| {
    let _is_asked = matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
});
isolated_task!(
    IsKilled,
    "is_killed",
    OnStopRequest::KillAfterGrace,
    |attempt| {
        let _number = attempt.number();
    }
);

#[test]
fn a_body_that_never_asks_for_a_stop_request_that_is_left_to_it_is_a_finding() {
    let passed = perennial::check(
        &Definitions::new()
            .task::<NeverAsks>()
            .task::<GivesItAway>()
            .task::<Asks>()
            .task::<IsKilled>(),
    )
    .expect("a finding does not fail the check");
    let finding = (CheckProblemCode::StopRequestNotRead, CheckSeverity::Finding);
    assert_eq!(
        finding_of(&passed),
        ["task gives_it_away", "task never_asks"].map(|task| (finding.0, finding.1, task))
    );
    assert!(
        passed.findings[0]
            .detail
            .contains("gives its attempt to code that the check does not read"),
        "{:?}",
        passed.findings[0]
    );
    assert!(
        passed.findings[1].detail.contains("never calls"),
        "{:?}",
        passed.findings[1]
    );
}

struct OtherTask;
#[perennial::task]
impl Task for OtherTask {
    const NAME: &'static str = "other_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).queue(Q_DEFAULT)
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

fn picked() -> NodeCall<(), (), NoError> {
    WorkTask::node_call(())
}

/// A graph with the check input `1` and the builder `$build`. `$build` is a `tt`: the attribute reads its tokens.
macro_rules! graph_of {
    ($struct:ident, $name:literal, |$g:ident, $input:ident| $build:tt) => {
        struct $struct;
        #[perennial::workflow]
        impl Graph for $struct {
            const NAME: &'static str = $name;
            const VERSION: u16 = 1;
            type Input = i64;
            type Output = ();
            fn spec() -> GraphSpec<Self> {
                GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1).queue(Q_DEFAULT)
            }
            fn build($g: &mut GraphBuilder, $input: i64) -> GraphEnd<()> $build
        }
    };
}

graph_of!(TwoBranches, "two_branches", |g, input| {
    if input > 100 {
        let other = g.task("other", OtherTask::node_call(()));
        return g.end(&other, AllOf::new().completed(&other));
    }
    let work = g.task("work", WorkTask::node_call(()));
    g.end(&work, AllOf::new().completed(&work))
});
graph_of!(PicksItsTask, "picks_its_task", |g, _input| {
    let work = g.task("work", picked());
    g.end(&work, AllOf::new().completed(&work))
});

struct PicksADeclaredTask;
#[perennial::workflow]
impl Graph for PicksADeclaredTask {
    const NAME: &'static str = "picks_a_declared_task";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
            .queue(Q_DEFAULT)
            .other_target(WorkTask::definition())
    }
    fn build(g: &mut GraphBuilder, _input: i64) -> GraphEnd<()> {
        let before = g.task("before", WorkTask::node_call(()));
        let work = g.task_after("work", picked(), AllOf::new().completed(&before));
        let after = g.task_after("after", picked(), AllOf::new().completed(&work));
        g.end(&after, AllOf::new().completed(&after))
    }
}

graph_of!(NeverCleansUp, "never_cleans_up", |g, _input| {
    let work = g.task("work", WorkTask::node_call(()));
    let report = g.task_after(
        "report",
        WorkTask::node_call(()),
        AllOf::new().completed(&work),
    );
    let cleanup = g.task_after(
        "cleanup",
        WorkTask::node_call(()),
        AllOf::new().ended(&work),
    );
    g.end(&report, AllOf::new().completed(&report).completed(&cleanup))
});
graph_of!(CleansUp, "cleans_up", |g, _input| {
    let work = g.task("work", WorkTask::node_call(()));
    let report = g.task_after(
        "report",
        WorkTask::node_call(()),
        AllOf::new().completed(&work),
    );
    let cleanup = g.task_after(
        "cleanup",
        WorkTask::node_call(()),
        AllOf::new().ended(&work),
    );
    g.end(&cleanup, AllOf::new().completed(&cleanup).ended(&report))
});

/// The codes of the problems of a refused check; none when the check passes.
fn refused_with(definitions: &Definitions) -> Vec<CheckProblemCode> {
    match perennial::check(definitions) {
        Ok(_passed) => Vec::new(),
        Err(invalid) => invalid
            .problems
            .iter()
            .map(|problem| problem.code)
            .collect(),
    }
}

#[test]
fn a_target_on_a_branch_that_no_check_input_takes_is_a_target_of_the_graph() {
    let listed = Definitions::new()
        .task::<WorkTask>()
        .task::<OtherTask>()
        .graph::<TwoBranches>();
    let passed = perennial::check(&listed).expect("each target is listed");
    assert!(passed.findings.is_empty(), "{:?}", passed.findings);
    // The branch is in no checked graph, so only the scan of the builder can know that its task is not listed.
    let without_the_other_task = Definitions::new().task::<WorkTask>().graph::<TwoBranches>();
    assert_eq!(
        refused_with(&without_the_other_task),
        [CheckProblemCode::DefinitionReferencedNotListed]
    );
}

#[test]
fn a_node_whose_target_the_scan_cannot_name_is_refused_with_no_other_targets() {
    let definitions = Definitions::new()
        .task::<WorkTask>()
        .graph::<PicksItsTask>();
    assert_eq!(
        refused_with(&definitions),
        [CheckProblemCode::WaitTargetsNotDeclared]
    );
}

#[test]
fn each_node_whose_target_the_scan_cannot_name_is_a_problem_also_beside_other_targets() {
    let refused = perennial::check(
        &Definitions::new()
            .task::<WorkTask>()
            .graph::<PicksADeclaredTask>(),
    )
    .expect_err("an .other_target does not replace the list of a call");
    let places: Vec<(CheckProblemCode, u32)> = refused
        .problems
        .iter()
        .map(|problem| match &problem.location {
            ProblemLocation::AtSource(source) => (problem.code, source.line),
            ProblemLocation::NoSource(cause) => panic!("the call has a place: {cause:?}"),
        })
        .collect();
    let first_line = places[0].1;
    assert_eq!(
        places,
        [
            (CheckProblemCode::WaitTargetsNotDeclared, first_line),
            (CheckProblemCode::WaitTargetsNotDeclared, first_line + 1),
        ]
    );
    assert!(
        refused.problems[0].detail.contains("calls `task_after`")
            && refused.problems[0].detail.contains("`.among([..])`"),
        "{:?}",
        refused.problems[0]
    );
}

#[test]
fn a_cleanup_node_behind_a_node_that_the_end_needs_is_refused_and_one_behind_a_node_that_may_fail_is_not()
 {
    let never = Definitions::new()
        .task::<WorkTask>()
        .graph::<NeverCleansUp>();
    assert_eq!(
        refused_with(&never),
        [CheckProblemCode::EndedNodeRequiredByEndJoin]
    );
    let cleans_up = Definitions::new().task::<WorkTask>().graph::<CleansUp>();
    assert_eq!(refused_with(&cleans_up), []);
}
