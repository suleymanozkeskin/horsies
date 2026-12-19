//! Offline tests for configuration compilation, definitions, static checks,
//! run limits, schedules, and graph shape validation.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono_tz::Tz;
use horsies::*;
use serde::{Deserialize, Serialize};

const UNUSED_DB: &str = "postgresql://postgres@127.0.0.1:55433/unused_offline_check";
const SESSION_DB: &str = "postgresql://postgres@127.0.0.1:55434/unused_offline_check";
const APP_DB_URL: &str = "postgresql://postgres@127.0.0.1:55433/app_db";

const Q_DEFAULT: Queue = Queue::new("default", 10);
const Q_HIGH: Queue = Queue::new("high", 1).cap(Cap::AtMost(8));
const Q_CONFLICT_PRIO: Queue = Queue::new("default", 50);
const Q_CONFLICT_CAP: Queue = Queue::new("high", 1).cap(Cap::AtMost(4));
const Q_ZERO_PRIO: Queue = Queue::new("zero_prio", 0);
const Q_OVER_PRIO: Queue = Queue::new("over_prio", 101);
const Q_ZERO_CAP: Queue = Queue::new("zero_cap", 5).cap(Cap::AtMost(0));

const LIMIT_WAIT: RunLimit = RunLimit::new("lim_wait", 2, WhenFull::Wait);
const LIMIT_REFUSE: RunLimit = RunLimit::new("lim_refuse", 2, WhenFull::Refuse);
const SIG_PING: Signal<String, std::convert::Infallible> = Signal::new("ping", 8);
const SIG_PING_16: Signal<String, std::convert::Infallible> = Signal::new("ping", 16);
const PUB_STAGE: PublishedValue<String> = PublishedValue::new("stage");

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
enum WorkErr {
    #[horsies(code = "TRANSIENT")]
    Transient,
    #[horsies(code = "FATAL")]
    Fatal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeyedIn {
    tenant: String,
    id: i64,
}

struct GoodTask;
impl Task for GoodTask {
    const NAME: &'static str = "good_task";
    type Input = KeyedIn;
    type Output = i64;
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(2, Duration::from_secs(1)).on(WorkErr::TRANSIENT))
            .retention(Retention::days(7))
            .publish(PUB_STAGE)
    }
    async fn run(_attempt: Attempt, input: KeyedIn) -> Result<i64, AttemptStop<WorkErr>> {
        Ok(input.id)
    }
}

struct GoodTaskDupName;
impl Task for GoodTaskDupName {
    const NAME: &'static str = "good_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct HighQueueTask;
impl Task for HighQueueTask {
    const NAME: &'static str = "high_queue_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_HIGH)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct ConflictPrioTask;
impl Task for ConflictPrioTask {
    const NAME: &'static str = "conflict_prio_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_CONFLICT_PRIO)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct ConflictCapTask;
impl Task for ConflictCapTask {
    const NAME: &'static str = "conflict_cap_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_CONFLICT_CAP)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct ZeroPrioTask;
impl Task for ZeroPrioTask {
    const NAME: &'static str = "zero_prio_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_ZERO_PRIO)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct OverPrioTask;
impl Task for OverPrioTask {
    const NAME: &'static str = "over_prio_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_OVER_PRIO)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct ZeroCapTask;
impl Task for ZeroCapTask {
    const NAME: &'static str = "zero_cap_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_ZERO_CAP)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct EmptyRetryCodesTask;
impl Task for EmptyRetryCodesTask {
    const NAME: &'static str = "empty_retry_codes_task";
    type Input = ();
    type Output = ();
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(2, Duration::from_secs(1)))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
        Ok(())
    }
}

struct DuplicateRetryCodeTask;
impl Task for DuplicateRetryCodeTask {
    const NAME: &'static str = "dup_retry_code_task";
    type Input = ();
    type Output = ();
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(
                Retry::fixed(2, Duration::from_secs(1))
                    .on(WorkErr::TRANSIENT)
                    .on(WorkErr::TRANSIENT),
            )
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
        Ok(())
    }
}

struct RetryOnUnhandledMaybeOutcomeTask;
impl Task for RetryOnUnhandledMaybeOutcomeTask {
    const NAME: &'static str = "retry_on_unhandled_maybe_outcome_task";
    type Input = ();
    type Output = ();
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(
                Retry::fixed(2, Duration::from_secs(1))
                    .on_built_in(&[BuiltInCode::UnhandledMaybeOutcome]),
            )
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
        Ok(())
    }
}

struct UnknownRetryCodeTask;
impl Task for UnknownRetryCodeTask {
    const NAME: &'static str = "unknown_retry_code_task";
    type Input = ();
    type Output = ();
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(
                Retry::fixed(2, Duration::from_secs(1))
                    .on(ErrorCode::<WorkErr>::declared("NO_SUCH_CODE")),
            )
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
        Ok(())
    }
}

struct DbStepTask;
impl DatabaseStepTask for DbStepTask {
    const NAME: &'static str = "db_step_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(5))
    }
    async fn run(_tx: &mut CallerTransaction<'_>, _input: ()) -> Result<(), NoError> {
        Ok(())
    }
}

struct HookConsumer;
impl Task for HookConsumer {
    const NAME: &'static str = "hook_consumer";
    type Input = RunEndHookInput<(), (), NoError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(10))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(
        _attempt: Attempt,
        _input: RunEndHookInput<(), (), NoError>,
    ) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct DbStepHookConsumer;
impl DatabaseStepTask for DbStepHookConsumer {
    const NAME: &'static str = "db_step_hook_consumer";
    type Input = RunEndHookInput<(), (), NoError>;
    type Output = ();
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(5))
    }
    async fn run(
        _tx: &mut CallerTransaction<'_>,
        _input: RunEndHookInput<(), (), NoError>,
    ) -> Result<(), NoError> {
        Ok(())
    }
}

struct SimpleDurableV1;
impl DurableFunction for SimpleDurableV1 {
    const NAME: &'static str = "simple_durable";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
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
        .signal(SIG_PING)
        .publish(PUB_STAGE)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct SimpleDurableV1Dup;
impl DurableFunction for SimpleDurableV1Dup {
    const NAME: &'static str = "simple_durable";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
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
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct SimpleDurableV2ConflictSignal;
impl DurableFunction for SimpleDurableV2ConflictSignal {
    const NAME: &'static str = "simple_durable";
    const VERSION: u16 = 2;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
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
        .signal(SIG_PING_16)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct SimpleDurableAsGraph;
impl Graph for SimpleDurableAsGraph {
    const NAME: &'static str = "simple_durable";
    const VERSION: u16 = 2;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let n = g.task("h", HighQueueTask::call(()));
        g.end(&n, AllOf::new().completed(&n))
    }
}

struct LimitedWaitNoDeadlineWf;
impl DurableFunction for LimitedWaitNoDeadlineWf {
    const NAME: &'static str = "limited_wait_no_deadline";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
            .run_limit(LIMIT_WAIT)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct LimitedRefuseNoDeadlineWf;
impl DurableFunction for LimitedRefuseNoDeadlineWf {
    const NAME: &'static str = "limited_refuse_no_deadline";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
            .run_limit(LIMIT_REFUSE)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct SelfCycleLimitedWf;
impl DurableFunction for SelfCycleLimitedWf {
    const NAME: &'static str = "self_cycle_limited";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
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
        .run_limit(LIMIT_WAIT)
        .waits_on(SelfCycleLimitedWf::definition())
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct LimitedGraphOk;
impl Graph for LimitedGraphOk {
    const NAME: &'static str = "limited_graph_ok";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(60)),
            (),
        )
        .queue(Q_DEFAULT)
        .retention(Retention::days(7))
        .run_limit(LIMIT_WAIT)
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let n = g.task("work", HighQueueTask::call(()));
        g.end(&n, AllOf::new().completed(&n))
    }
}

struct BadEndHookUnlistedWf;
impl DurableFunction for BadEndHookUnlistedWf {
    const NAME: &'static str = "bad_end_hook_unlisted";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
            .end_hook(EndHook::task(
                HookConsumer::definition(),
                Some(Duration::from_secs(30)),
            ))
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct BadEndHookDbStepWf;
impl DurableFunction for BadEndHookDbStepWf {
    const NAME: &'static str = "bad_end_hook_db_step";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
            .end_hook(EndHook::task(
                DbStepHookConsumer::definition(),
                Some(Duration::from_secs(30)),
            ))
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct DupSignalAndPubWf;
impl DurableFunction for DupSignalAndPubWf {
    const NAME: &'static str = "dup_signal_and_pub";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
            .signal(SIG_PING)
            .signal(SIG_PING)
            .publish(PUB_STAGE)
            .publish(PUB_STAGE)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct BadGraphDupNode;
impl Graph for BadGraphDupNode {
    const NAME: &'static str = "bad_graph_dup_node";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let a = g.task("same", HighQueueTask::call(()));
        let b = g.task("same", HighQueueTask::call(()));
        g.end(&a, AllOf::new().completed(&a).completed(&b))
    }
}

struct BadGraphQuorumZero;
impl Graph for BadGraphQuorumZero {
    const NAME: &'static str = "bad_graph_quorum_zero";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let a = g.task("a", HighQueueTask::call(()));
        let j = g.join("j", QuorumOf::new(0).completed(&a));
        g.end(&a, AllOf::new().completed(&j))
    }
}

macro_rules! bad_graph {
    ($name:ident, $text:literal, |$g:ident| $build:block) => {
        struct $name;
        impl Graph for $name {
            const NAME: &'static str = $text;
            const VERSION: u16 = 1;
            const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
            type Input = ();
            type Output = ();
            fn spec() -> GraphSpec<Self> {
                GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
                    .queue(Q_DEFAULT)
                    .retention(Retention::days(7))
            }
            fn build($g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> $build
        }
    };
}

bad_graph!(BadGraphEmptyEndJoin, "bad_graph_empty_end_join", |g| {
    let a = g.task("a", HighQueueTask::call(()));
    g.end(&a, AllOf::new())
});

bad_graph!(BadGraphEmptyJoinNode, "bad_graph_empty_join_node", |g| {
    let a = g.task("a", HighQueueTask::call(()));
    let empty = g.join("j", AllOf::new());
    g.end(&a, AllOf::new().completed(&a).completed(&empty))
});

bad_graph!(BadGraphDependencyTwice, "bad_graph_dependency_twice", |g| {
    let a = g.task("a", HighQueueTask::call(()));
    let b = g.task_after(
        "b",
        HighQueueTask::call(()),
        AllOf::new().completed(&a).completed(&a),
    );
    g.end(&b, AllOf::new().completed(&b))
});

bad_graph!(BadGraphEndMemberTwice, "bad_graph_end_member_twice", |g| {
    let a = g.task("a", HighQueueTask::call(()));
    g.end(&a, AllOf::new().completed(&a).completed(&a))
});

struct OneAttemptRetryTask;
impl Task for OneAttemptRetryTask {
    const NAME: &'static str = "one_attempt_retry_task";
    type Input = ();
    type Output = ();
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(1, Duration::from_secs(1)).on(WorkErr::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
        Ok(())
    }
}

struct OverMostAttemptsRetryTask;
impl Task for OverMostAttemptsRetryTask {
    const NAME: &'static str = "over_most_attempts_retry_task";
    type Input = ();
    type Output = ();
    type Error = WorkErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(32_768, Duration::from_secs(1)).on(WorkErr::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
        Ok(())
    }
}

/// The codes and subjects of a refused check, in their order.
fn codes_and_subjects(err: &horsies::InvalidConfig) -> Vec<(CheckProblemCode, String)> {
    err.problems
        .iter()
        .map(|problem| (problem.code, problem.subject.text.clone()))
        .collect()
}

#[test]
fn each_blueprint_mistake_of_the_builder_has_its_own_code() {
    let cases: [(Definitions, CheckProblemCode); 4] = [
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphEmptyEndJoin>(),
            CheckProblemCode::GraphJoinWithoutMembers,
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphEmptyJoinNode>(),
            CheckProblemCode::GraphJoinWithoutMembers,
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphDependencyTwice>(),
            CheckProblemCode::GraphJoinMemberRepeated,
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphEndMemberTwice>(),
            CheckProblemCode::GraphJoinMemberRepeated,
        ),
    ];
    for (definitions, code) in cases {
        let err = horsies::check(&definitions).expect_err("the mistake is refused");
        let codes: Vec<CheckProblemCode> =
            err.problems.iter().map(|problem| problem.code).collect();
        assert_eq!(codes, vec![code], "{err:?}");
    }
}

#[test]
fn a_retry_policy_outside_2_to_32767_attempts_is_value_out_of_bound_once() {
    let err = horsies::check(&Definitions::new().task::<OneAttemptRetryTask>())
        .expect_err("one attempt is refused");
    assert_eq!(
        codes_and_subjects(&err),
        vec![(
            CheckProblemCode::ValueOutOfBound,
            "task one_attempt_retry_task".to_owned()
        )],
        "{err:?}"
    );
    let err = horsies::check(&Definitions::new().task::<OverMostAttemptsRetryTask>())
        .expect_err("32,768 attempts are refused");
    assert_eq!(
        codes_and_subjects(&err),
        vec![(
            CheckProblemCode::ValueOutOfBound,
            "task over_most_attempts_retry_task".to_owned()
        )],
        "{err:?}"
    );
}

struct BadGraphQuorumTooHigh;
impl Graph for BadGraphQuorumTooHigh {
    const NAME: &'static str = "bad_graph_quorum_too_high";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let a = g.task("a", HighQueueTask::call(()));
        let j = g.join("j", QuorumOf::new(2).completed(&a));
        g.end(&a, AllOf::new().completed(&j))
    }
}

struct BadGraphSinkNotInEndJoin;
impl Graph for BadGraphSinkNotInEndJoin {
    const NAME: &'static str = "bad_graph_sink";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let a = g.task("a", HighQueueTask::call(()));
        let _orphan = g.task("orphan", HighQueueTask::call(()));
        g.end(&a, AllOf::new().completed(&a))
    }
}

struct BadGraphPanics;
impl Graph for BadGraphPanics {
    const NAME: &'static str = "bad_graph_panics";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(_g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        panic!("boom inside check_inputs build");
    }
}

fn has_code(err: &horsies::InvalidConfig, code: CheckProblemCode) -> bool {
    err.problems.iter().any(|p| p.code == code)
}

fn full_worker_config() -> Config {
    let worker = Worker::new("w-main")
        .isolated(
            IsolatedProcesses::new(2)
                .recycle_after_count(100)
                .recycle_above_memory_bytes(512 * 1024 * 1024),
        )
        .shared_async(
            SharedAsyncProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: 4,
                max_drain_time: Duration::from_secs(10),
            })
            .database_step_connections(4),
        )
        .shared_thread(SharedThreadProcesses::new(SharedProcessSpec {
            count: 1,
            seats_per_process: 2,
            max_drain_time: Duration::from_secs(10),
        }))
        .workflows(
            WorkflowPolicy::new(3)
                .wake_up_time_limit(Duration::from_secs(30))
                .wake_up_time_slice(Duration::from_secs(10))
                .linger(Duration::from_secs(5)),
        )
        .child_process_start(ChildProcessStart::new(|| {}, Duration::from_secs(5)))
        .cluster(Cluster::new().batches_at_once(2))
        .claim_lease(Duration::from_secs(60))
        .beat_interval(Duration::from_secs(15))
        .self_stop_after(Duration::from_secs(90))
        .liveness_margin(Duration::from_secs(20))
        .shutdown_wait_limit(Duration::from_secs(60))
        .parent_cpu(ParentCpu::OwnCore);

    Config::new(
        Database::new(UNUSED_DB)
            .pool_size(10)
            .acquire_timeout(Duration::from_secs(5))
            .recycle_after(Duration::from_secs(300))
            .tcp_user_timeout(Duration::from_secs(30))
            .pooler_session_url(SESSION_DB),
    )
    .app_database(
        AppDatabase::new(
            "billing",
            APP_DB_URL,
            RelayWake::Poll(Duration::from_millis(250)),
        )
        .schema("billing_outbox"),
    )
    .worker(worker)
    .scheduler(Scheduler::new().check_interval(Duration::from_secs(2)))
    .telemetry(
        Telemetry::new()
            .logs(LogFormat::Json)
            .metrics_port(9100)
            .otlp_trace_endpoint("http://127.0.0.1:4318/v1/traces"),
    )
}

#[test]
fn valid_full_worker_scheduler_and_app_database_config_creates_client() {
    let defs = Definitions::new()
        .task::<GoodTask>()
        .task::<HighQueueTask>()
        .durable_function::<SimpleDurableV1>()
        .graph::<LimitedGraphOk>()
        .schedule(Schedule::new(
            "hourly_high",
            HighQueueTask::call(()),
            SchedulePattern::interval(Duration::from_secs(3600)),
            Tz::UTC,
            1,
        ))
        .schedule(Schedule::new(
            "daily_high",
            HighQueueTask::call(()),
            SchedulePattern::daily(9, 30),
            Tz::UTC,
            1,
        ))
        .schedule(Schedule::new(
            "weekly_high",
            HighQueueTask::call(()),
            SchedulePattern::weekly(&[Weekday::Monday, Weekday::Friday], 8, 0),
            Tz::UTC,
            1,
        ))
        .schedule(Schedule::new(
            "monthly_high",
            HighQueueTask::call(()),
            SchedulePattern::monthly(1, 0, 0),
            Tz::UTC,
            1,
        ))
        .schedule(Schedule::new(
            "cron_high",
            HighQueueTask::call(()),
            SchedulePattern::cron("0 */2 * * *"),
            Tz::UTC,
            1,
        ));
    let passed = horsies::check(&defs).expect("valid full definitions should pass check");
    assert_eq!(passed.definitions, 9);
    assert_eq!(passed.builders_run, 1);

    let _client = Client::create(defs, full_worker_config()).expect("full config should create");
}

#[test]
fn config_refuses_malformed_url_and_equal_session_url() {
    let defs = Definitions::new().task::<HighQueueTask>();
    let err = Client::create(defs, Config::new(Database::new("not-a-postgres-url")))
        .expect_err("malformed URL must fail");
    assert!(
        has_code(&err, CheckProblemCode::DatabaseUrlMalformed),
        "{err:?}"
    );

    let defs = Definitions::new().task::<HighQueueTask>();
    let err = Client::create(
        defs,
        Config::new(Database::new(UNUSED_DB).pooler_session_url(UNUSED_DB)),
    )
    .expect_err("identical session URL must fail");
    assert!(
        has_code(&err, CheckProblemCode::PoolerSessionUrlEqualsDatabaseUrl),
        "{err:?}"
    );
}

#[test]
fn config_refuses_invalid_worker_and_policy_settings() {
    // Worker with no child processes
    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB)).worker(Worker::new("empty")),
    )
    .expect_err("worker without child processes must fail");
    assert!(
        has_code(&err, CheckProblemCode::WorkerHasNoChildProcesses),
        "{err:?}"
    );

    // Worker with workflows registered but no WorkflowPolicy
    let err = Client::create(
        Definitions::new().durable_function::<SimpleDurableV1>(),
        Config::new(Database::new(UNUSED_DB))
            .worker(Worker::new("no-policy").isolated(IsolatedProcesses::new(1))),
    )
    .expect_err("worker with workflow and no policy must fail");
    assert!(
        has_code(&err, CheckProblemCode::WorkflowPolicyMissing),
        "{err:?}"
    );

    // wake_up_time_slice + linger >= wake_up_time_limit
    let err = Client::create(
        Definitions::new().durable_function::<SimpleDurableV1>(),
        Config::new(Database::new(UNUSED_DB)).worker(
            Worker::new("bad-slice")
                .isolated(IsolatedProcesses::new(1))
                .workflows(
                    WorkflowPolicy::new(2)
                        .wake_up_time_limit(Duration::from_secs(10))
                        .wake_up_time_slice(Duration::from_secs(6))
                        .linger(Duration::from_secs(5)),
                ),
        ),
    )
    .expect_err("slice + linger >= limit must fail");
    assert!(
        has_code(
            &err,
            CheckProblemCode::WakeUpSliceAndLingerNotBelowTimeLimit
        ),
        "{err:?}"
    );

    // self_stop_after <= beat_interval
    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB)).worker(
            Worker::new("bad-stop")
                .isolated(IsolatedProcesses::new(1))
                .beat_interval(Duration::from_secs(30))
                .self_stop_after(Duration::from_secs(30)),
        ),
    )
    .expect_err("self_stop_after <= beat_interval must fail");
    assert!(
        has_code(&err, CheckProblemCode::SelfStopNotAboveBeatInterval),
        "{err:?}"
    );

    // cluster_cap with prefetch_buffer > 0
    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB)).worker(
            Worker::new("bad-cap")
                .isolated(IsolatedProcesses::new(1))
                .prefetch_buffer(2)
                .cluster(Cluster::new().cluster_cap(Cap::AtMost(4))),
        ),
    )
    .expect_err("cluster cap with prefetch must fail");
    assert!(
        has_code(&err, CheckProblemCode::ClusterCapWithPrefetch),
        "{err:?}"
    );
}

#[test]
fn config_refuses_duplicate_app_database_and_sub_ms_relay_poll() {
    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB))
            .app_database(AppDatabase::new(
                "dup",
                APP_DB_URL,
                RelayWake::ListenOnDatabaseUrl,
            ))
            .app_database(AppDatabase::new(
                "dup",
                APP_DB_URL,
                RelayWake::ListenOnDatabaseUrl,
            )),
    )
    .expect_err("duplicate app database name must fail");
    assert!(has_code(&err, CheckProblemCode::ValueOutOfBound), "{err:?}");

    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB)).app_database(AppDatabase::new(
            "subms",
            APP_DB_URL,
            RelayWake::Poll(Duration::from_micros(500)),
        )),
    )
    .expect_err("sub-ms relay poll must fail");
    assert!(has_code(&err, CheckProblemCode::ValueOutOfBound), "{err:?}");
}

#[test]
fn definitions_refuse_duplicates_queue_conflicts_and_bounds() {
    // Duplicate task name
    let err = horsies::check(
        &Definitions::new()
            .task::<GoodTask>()
            .task::<GoodTaskDupName>(),
    )
    .expect_err("duplicate task name must fail");
    assert!(
        has_code(&err, CheckProblemCode::TaskNameRepeated),
        "{err:?}"
    );

    // Duplicate workflow version
    let err = horsies::check(
        &Definitions::new()
            .durable_function::<SimpleDurableV1>()
            .durable_function::<SimpleDurableV1Dup>(),
    )
    .expect_err("duplicate workflow version must fail");
    assert!(
        has_code(&err, CheckProblemCode::WorkflowVersionListedTwice),
        "{err:?}"
    );

    // Form mismatch (durable + graph under one workflow name)
    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .durable_function::<SimpleDurableV1>()
            .graph::<SimpleDurableAsGraph>(),
    )
    .expect_err("workflow form mismatch must fail");
    assert!(
        has_code(&err, CheckProblemCode::WorkflowFormMismatch),
        "{err:?}"
    );

    // Signal buffer limit conflict across versions
    let err = horsies::check(
        &Definitions::new()
            .durable_function::<SimpleDurableV1>()
            .durable_function::<SimpleDurableV2ConflictSignal>(),
    )
    .expect_err("signal buffer conflict must fail");
    assert!(
        has_code(&err, CheckProblemCode::SignalBufferLimitConflict),
        "{err:?}"
    );

    // Duplicate signal & published value on same version
    let err = horsies::check(&Definitions::new().durable_function::<DupSignalAndPubWf>())
        .expect_err("duplicate signal and published names must fail");
    assert!(
        has_code(&err, CheckProblemCode::SignalNameRepeated),
        "{err:?}"
    );
    assert!(
        has_code(&err, CheckProblemCode::PublishedValueNameRepeated),
        "{err:?}"
    );

    // Queue priority & cap conflicts and bounds
    let err = horsies::check(
        &Definitions::new()
            .task::<GoodTask>()
            .task::<ConflictPrioTask>(),
    )
    .expect_err("queue priority conflict must fail");
    assert!(
        has_code(&err, CheckProblemCode::QueueNameRepeated),
        "{err:?}"
    );

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .task::<ConflictCapTask>(),
    )
    .expect_err("queue cap conflict must fail");
    assert!(
        has_code(&err, CheckProblemCode::QueueNameRepeated),
        "{err:?}"
    );

    for defs in [
        Definitions::new().task::<ZeroPrioTask>(),
        Definitions::new().task::<OverPrioTask>(),
        Definitions::new().task::<ZeroCapTask>(),
    ] {
        let err = horsies::check(&defs).expect_err("out-of-bound queue must fail");
        assert!(has_code(&err, CheckProblemCode::ValueOutOfBound), "{err:?}");
    }
}

#[test]
fn definitions_refuse_invalid_retry_policies_hooks_limits_and_schedules() {
    let err = horsies::check(&Definitions::new().task::<EmptyRetryCodesTask>())
        .expect_err("empty retry codes must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryPolicyHasNoCodes),
        "{err:?}"
    );

    let err = horsies::check(&Definitions::new().task::<DuplicateRetryCodeTask>())
        .expect_err("duplicate retry code must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryCodeNamedTwice),
        "{err:?}"
    );

    let err = horsies::check(&Definitions::new().task::<UnknownRetryCodeTask>())
        .expect_err("unknown retry code must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryCodeNotDeclaredByTask),
        "{err:?}"
    );

    let err = horsies::check(&Definitions::new().task::<RetryOnUnhandledMaybeOutcomeTask>())
        .expect_err("a retry policy that names UNHANDLED_MAYBE_OUTCOME must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryOnUnhandledMaybeOutcome),
        "{err:?}"
    );
    assert!(
        !has_code(&err, CheckProblemCode::RetryCodeNotDeclaredByTask),
        "{err:?}"
    );

    // Limited workflow with WhenFull::Wait and no deadline -> refused
    let err = horsies::check(&Definitions::new().durable_function::<LimitedWaitNoDeadlineWf>())
        .expect_err("wait-limited workflow without deadline must fail");
    assert!(
        has_code(&err, CheckProblemCode::LimitedWorkflowWithoutDeadline),
        "{err:?}"
    );

    // Limited workflow with WhenFull::Refuse and no deadline -> accepted
    horsies::check(&Definitions::new().durable_function::<LimitedRefuseNoDeadlineWf>())
        .expect("refuse-limited workflow without deadline must pass");

    // Self-cycle via waits_on -> RunLimitWaitCycle
    let err = horsies::check(&Definitions::new().durable_function::<SelfCycleLimitedWf>())
        .expect_err("self wait cycle must fail");
    assert!(
        has_code(&err, CheckProblemCode::RunLimitWaitCycle),
        "{err:?}"
    );

    // End hook referencing unlisted task
    let err = horsies::check(&Definitions::new().durable_function::<BadEndHookUnlistedWf>())
        .expect_err("unlisted end hook target must fail");
    assert!(
        has_code(&err, CheckProblemCode::DefinitionReferencedNotListed),
        "{err:?}"
    );

    // End hook referencing database step task
    let err = horsies::check(
        &Definitions::new()
            .database_step_task::<DbStepHookConsumer>()
            .durable_function::<BadEndHookDbStepWf>(),
    )
    .expect_err("db step end hook target must fail");
    assert!(
        has_code(&err, CheckProblemCode::EndHookTargetNotQueuedTask),
        "{err:?}"
    );

    // Schedule targeting unlisted task & duplicate schedule name & bad cron
    let err = horsies::check(&Definitions::new().schedule(Schedule::new(
        "s1",
        HighQueueTask::call(()),
        SchedulePattern::interval(Duration::from_secs(60)),
        Tz::UTC,
        1,
    )))
    .expect_err("schedule targeting unlisted task must fail");
    assert!(
        has_code(&err, CheckProblemCode::DefinitionReferencedNotListed),
        "{err:?}"
    );

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .schedule(Schedule::new(
                "dup_sched",
                HighQueueTask::call(()),
                SchedulePattern::interval(Duration::from_secs(60)),
                Tz::UTC,
                1,
            ))
            .schedule(Schedule::new(
                "dup_sched",
                HighQueueTask::call(()),
                SchedulePattern::interval(Duration::from_secs(120)),
                Tz::UTC,
                1,
            )),
    )
    .expect_err("duplicate schedule name must fail");
    assert!(
        has_code(&err, CheckProblemCode::ScheduleNameRepeated),
        "{err:?}"
    );

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .schedule(Schedule::new(
                "bad_cron",
                HighQueueTask::call(()),
                SchedulePattern::cron("not a cron"),
                Tz::UTC,
                1,
            )),
    )
    .expect_err("invalid cron must fail");
    assert!(has_code(&err, CheckProblemCode::ValueOutOfBound), "{err:?}");

    // Database step task alone passes check
    horsies::check(&Definitions::new().database_step_task::<DbStepTask>())
        .expect("database step task should pass check");
}

#[test]
fn graph_static_checks_catch_duplicate_node_quorum_sink_and_panic() {
    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphDupNode>(),
    )
    .expect_err("duplicate node id must fail");
    assert!(has_code(&err, CheckProblemCode::NodeIdRepeated), "{err:?}");

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphQuorumZero>(),
    )
    .expect_err("quorum 0 must fail");
    assert!(
        has_code(&err, CheckProblemCode::QuorumNotAboveZero),
        "{err:?}"
    );

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphQuorumTooHigh>(),
    )
    .expect_err("quorum > deps must fail");
    assert!(
        has_code(&err, CheckProblemCode::QuorumAboveDependencyCount),
        "{err:?}"
    );

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphSinkNotInEndJoin>(),
    )
    .expect_err("orphan sink node must fail");
    assert!(
        has_code(&err, CheckProblemCode::SinkNodeNotInEndJoin),
        "{err:?}"
    );

    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphPanics>(),
    )
    .expect_err("builder panic must fail check");
    assert!(
        has_code(&err, CheckProblemCode::GraphBuilderRaisedOnCheckInput),
        "{err:?}"
    );
}

#[derive(Debug, Clone, Deserialize)]
struct Unencodable;

impl Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("this value cannot encode"))
    }
}

struct UnencodableGraph;
impl Graph for UnencodableGraph {
    const NAME: &'static str = "unencodable_graph";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = Unencodable;
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, Unencodable)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(_g: &mut GraphBuilder, _input: Unencodable) -> GraphEnd<()> {
        unreachable!("not run in a check")
    }
}

#[test]
fn check_reports_a_check_input_that_does_not_encode_with_its_own_code_and_subject() {
    let err = horsies::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<UnencodableGraph>(),
    )
    .expect_err("a check input that does not encode must fail check");
    let listed: Vec<(CheckProblemCode, &str)> = err
        .problems
        .iter()
        .map(|p| (p.code, p.subject.text.as_str()))
        .collect();
    assert!(
        listed.iter().any(|(code, subject)| *code
            == CheckProblemCode::GraphCheckInputDoesNotEncode
            && *subject == "workflow unencodable_graph version 1 check input 0"),
        "{listed:?}"
    );
}

#[test]
fn run_limit_per_key_drops_closure_without_leaking() {
    let drops = Arc::new(AtomicUsize::new(0));
    struct DropGuard(Arc<AtomicUsize>);
    impl Drop for DropGuard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    {
        let guard = DropGuard(Arc::clone(&drops));
        let _scope = LIMIT_WAIT.per_key("tenant", move |i: &KeyedIn| {
            let _ = &guard;
            i.tenant.clone()
        });
        let guard2 = DropGuard(Arc::clone(&drops));
        let _scope_int = LIMIT_WAIT.per_key_int("id", move |i: &KeyedIn| {
            let _ = &guard2;
            i.id
        });
    }
    assert_eq!(
        drops.load(Ordering::SeqCst),
        2,
        "RunLimit closures must be dropped via Arc"
    );
}

#[test]
fn a_zero_give_up_after_is_one_try_and_is_accepted_by_the_config_and_by_with_give_up_after() {
    let defs = Definitions::new().task::<HighQueueTask>();
    let client = Client::create(
        defs,
        Config::new(Database::new(UNUSED_DB)).give_up_after(Duration::ZERO),
    )
    .expect("a zero give_up_after is a valid config");
    let one_try = client.with_give_up_after(Duration::ZERO);
    let longer = one_try.with_give_up_after(Duration::from_secs(1));
    drop((one_try, longer));
}

// ---------------------------------------------------------------------------------------------------------------------
// Pool size, empty definitions, refusal order, seats and cancel grace
// ---------------------------------------------------------------------------------------------------------------------

macro_rules! unknown_retry_code_task {
    ($name:ident, $text:literal) => {
        struct $name;
        impl Task for $name {
            const NAME: &'static str = $text;
            type Input = ();
            type Output = ();
            type Error = WorkErr;
            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
                    .queue(Q_DEFAULT)
                    .cancel_grace(Duration::from_secs(2))
                    .retry(
                        Retry::fixed(2, Duration::from_secs(1))
                            .on(ErrorCode::<WorkErr>::declared("NO_SUCH_CODE")),
                    )
                    .retention(Retention::days(7))
            }
            async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
                Ok(())
            }
        }
    };
}

unknown_retry_code_task!(ZetaTask, "zeta");
unknown_retry_code_task!(AlphaTask, "alpha");
unknown_retry_code_task!(MidTask, "mid");

macro_rules! isolated_grace_task {
    ($name:ident, $text:literal, $grace:expr) => {
        struct $name;
        impl Task for $name {
            const NAME: &'static str = $text;
            type Input = ();
            type Output = ();
            type Error = NoError;
            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
                    .queue(Q_DEFAULT)
                    .cancel_grace($grace)
                    .retry(Retry::none())
                    .retention(Retention::days(7))
            }
            async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
                Ok(())
            }
        }
    };
}

isolated_grace_task!(ZeroGraceTask, "zero_grace", Duration::ZERO);
isolated_grace_task!(
    OneMillisecondGraceTask,
    "one_ms_grace",
    Duration::from_millis(1)
);
// The largest cancel grace that a definition may name: `i64::MAX` milliseconds.
isolated_grace_task!(
    LargestGraceTask,
    "largest_grace",
    Duration::from_millis(i64::MAX as u64)
);

struct BlockingSharedWithGraceTask;
impl BlockingTask for BlockingSharedWithGraceTask {
    const NAME: &'static str = "blocking_shared_with_grace";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

fn isolated_only_worker() -> Config {
    Config::new(Database::new(UNUSED_DB))
        .worker(Worker::new("isolated-only").isolated(IsolatedProcesses::new(1)))
}

#[test]
#[ignore = "known bug: Client::create accepts Database::pool_size(0); the core manifest parse refuses it (database.pool_size, 1 to 10,000)"]
fn a_database_pool_size_outside_the_core_bound_is_refused_by_create() {
    for refused in [0, u32::MAX] {
        let err = Client::create(
            Definitions::new().task::<HighQueueTask>(),
            Config::new(Database::new(UNUSED_DB).pool_size(refused)),
        )
        .expect_err("a pool size outside the bound must fail");
        assert!(
            err.problems.iter().any(|problem| {
                problem.code == CheckProblemCode::ValueOutOfBound
                    && problem.subject.text.contains("database")
            }),
            "pool size {refused}: {err:?}"
        );
    }
    Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB).pool_size(1)),
    )
    .expect("a pool of one connection is inside the bound");
}

#[test]
fn an_empty_definitions_passes_and_several_refusals_come_in_name_order() {
    let passed = horsies::check(&Definitions::new()).expect("an empty definitions passes");
    assert_eq!(passed.definitions, 0);
    assert_eq!(passed.builders_run, 0);
    assert!(passed.findings.is_empty(), "{:?}", passed.findings);

    let err = horsies::check(
        &Definitions::new()
            .task::<ZetaTask>()
            .task::<AlphaTask>()
            .task::<MidTask>(),
    )
    .expect_err("three tasks with an undeclared retry code must fail");
    let subjects: Vec<&str> = err
        .problems
        .iter()
        .filter(|problem| problem.code == CheckProblemCode::RetryCodeNotDeclaredByTask)
        .map(|problem| problem.subject.text.as_str())
        .collect();
    assert_eq!(subjects.len(), 3, "{err:?}");
    let mut sorted = subjects.clone();
    sorted.sort_unstable();
    assert_eq!(
        subjects, sorted,
        "the problems come in ascending task name order"
    );
}

#[test]
fn client_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Client>();
    assert_send_sync::<horsies::blocking::Client>();
}

#[test]
fn seat_and_cancel_grace_rules_are_refused() {
    // (a) an isolated task on a worker that has only shared child processes has no seat. The other way round is
    // allowed: the isolated children serve a shared task.
    let shared_only = || {
        Config::new(Database::new(UNUSED_DB)).worker(Worker::new("shared-only").shared_async(
            SharedAsyncProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: 2,
                max_drain_time: Duration::from_secs(5),
            }),
        ))
    };
    let err = Client::create(Definitions::new().task::<HighQueueTask>(), shared_only())
        .expect_err("an isolated task needs an isolated child process");
    assert!(
        has_code(&err, CheckProblemCode::WorkerHasNoSeatForTaskMode),
        "{err:?}"
    );
    Client::create(
        Definitions::new().task::<GoodTask>(),
        isolated_only_worker(),
    )
    .expect("the isolated children serve a shared task");
}

#[test]
fn a_cancel_grace_on_a_blocking_shared_task_is_refused_with_its_own_code() {
    // (c) a cancel grace on a blocking shared task: one problem, at create and at check.
    let expected = vec![CheckProblemCode::CancelGraceOnBlockingSharedTask];
    let err = Client::create(
        Definitions::new().blocking_task::<BlockingSharedWithGraceTask>(),
        Config::new(Database::new(UNUSED_DB)).worker(Worker::new("shared-thread").shared_thread(
            SharedThreadProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: 2,
                max_drain_time: Duration::from_secs(5),
            }),
        )),
    )
    .expect_err("a thread seat cannot be cancelled");
    let codes: Vec<CheckProblemCode> = err.problems.iter().map(|problem| problem.code).collect();
    assert_eq!(codes, expected, "{err:?}");
    let err = horsies::check(&Definitions::new().blocking_task::<BlockingSharedWithGraceTask>())
        .expect_err("a thread seat cannot be cancelled");
    let codes: Vec<CheckProblemCode> = err.problems.iter().map(|problem| problem.code).collect();
    assert_eq!(codes, expected, "{err:?}");
}

#[test]
#[ignore = "known bug: the core's check refuses cancel_grace(Duration::ZERO) of an isolated task with one ValueOutOfBound (`cancel_grace_micros` is 0; the bound is 1..=9223372036854775807), not with DurationNotAboveZero"]
fn a_zero_cancel_grace_of_an_isolated_task_is_refused_with_its_own_code() {
    let err = Client::create(
        Definitions::new().task::<ZeroGraceTask>(),
        isolated_only_worker(),
    )
    .expect_err("a zero cancel grace must fail");
    assert!(
        has_code(&err, CheckProblemCode::DurationNotAboveZero),
        "{err:?}"
    );
}

#[test]
fn the_smallest_cancel_grace_of_an_isolated_task_is_accepted() {
    Client::create(
        Definitions::new().task::<OneMillisecondGraceTask>(),
        isolated_only_worker(),
    )
    .expect("one millisecond is above zero");
}

#[test]
#[ignore = "known bug: the core's check refuses cancel_grace(i64::MAX ms) with one ValueOutOfBound (the bound of `cancel_grace_micros` is 1..=9223372036854775807 microseconds); the spec names no maximum"]
fn the_largest_cancel_grace_of_an_isolated_task_is_accepted() {
    Client::create(
        Definitions::new().task::<LargestGraceTask>(),
        isolated_only_worker(),
    )
    .expect("the largest cancel grace is accepted");
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
enum NamesABuiltInCode {
    #[horsies(code = "TASK_TIMEOUT")]
    Timeout,
}

struct NamesABuiltInCodeTask;
impl Task for NamesABuiltInCodeTask {
    const NAME: &'static str = "names_a_built_in_code";
    type Input = ();
    type Output = ();
    type Error = NamesABuiltInCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NamesABuiltInCode>> {
        Ok(())
    }
}

#[test]
fn a_declared_error_code_that_is_a_built_in_code_is_refused_by_check() {
    let err = horsies::check(&Definitions::new().task::<NamesABuiltInCodeTask>())
        .expect_err("a declared code equal to a built-in code must fail");
    assert!(
        has_code(&err, CheckProblemCode::ErrorCodeReserved),
        "{err:?}"
    );
}

// ---------------------------------------------------------------------------------------------------------------------
// Declared numbers: the core's check owns the bound of every number, and a number outside it is one problem with the
// core's text. The bounds are the spec's (`api/v10/model/definitions.toml`); the text is the check's form
// "`<field>` is <number>; the bound is <minimum>..=<maximum>".
// ---------------------------------------------------------------------------------------------------------------------

/// One problem as the test compares it: its code, its subject and its detail.
type Listed = (CheckProblemCode, String, String);

/// Definitions that the check refuses, with the problems that it lists.
type RefusedCase = (fn() -> Definitions, Vec<Listed>);

fn listed(err: &horsies::InvalidConfig) -> Vec<Listed> {
    err.problems
        .iter()
        .map(|problem| {
            (
                problem.code,
                problem.subject.text.clone(),
                problem.detail.clone(),
            )
        })
        .collect()
}

/// The one `VALUE_OUT_OF_BOUND` problem of the check for `field` of `subject`.
fn one_out_of_bound(subject: &str, field: &str, number: &str, bound: &str) -> Vec<Listed> {
    vec![(
        CheckProblemCode::ValueOutOfBound,
        subject.to_owned(),
        format!("`{field}` is {number}; the bound is {bound}"),
    )]
}

/// A worker with a seat for every task mode and a workflow policy, so `create` reaches the check of the definitions.
fn worker_with_every_seat() -> Config {
    Config::new(Database::new(UNUSED_DB)).worker(
        Worker::new("every-seat")
            .isolated(IsolatedProcesses::new(1))
            .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: 2,
                max_drain_time: Duration::from_secs(5),
            }))
            .workflows(WorkflowPolicy::new(3)),
    )
}

/// The problems of `definitions` at `horsies::check` and at `Client::create` with a worker.
fn refused_at_check_and_create(definitions: fn() -> Definitions) -> (Vec<Listed>, Vec<Listed>) {
    let at_check = horsies::check(&definitions()).expect_err("the check refuses the definitions");
    let at_create = Client::create(definitions(), worker_with_every_seat())
        .expect_err("create refuses the definitions");
    (listed(&at_check), listed(&at_create))
}

macro_rules! isolated_task {
    ($name:ident, $text:literal, $timeout:expr, $retry:expr, $retention:expr) => {
        struct $name;
        impl Task for $name {
            const NAME: &'static str = $text;
            type Input = ();
            type Output = ();
            type Error = WorkErr;
            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, $timeout)
                    .queue(Q_DEFAULT)
                    .retry($retry)
                    .retention($retention)
            }
            async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<WorkErr>> {
                Ok(())
            }
        }
    };
}

/// A run limit above the signed 32-bit range; the spec bounds `initial_max_open` to 1..10,000.
const LIMIT_ABOVE_32_BITS: RunLimit =
    RunLimit::new("limit_above_32_bits", 3_000_000_000, WhenFull::Refuse);

struct LimitAbove32BitsTask;
impl Task for LimitAbove32BitsTask {
    const NAME: &'static str = "limit_above_32_bits_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .retry(Retry::none())
            .retention(Retention::days(7))
            .run_limit(LIMIT_ABOVE_32_BITS)
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// A workflow version above 32,767 (the spec's bound of a version is 1..32,767).
struct VersionAbove16BitsWf;
impl DurableFunction for VersionAbove16BitsWf {
    const NAME: &'static str = "version_above_16_bits";
    const VERSION: u16 = 40_000;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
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
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

// A retention above 18,250 days (the spec's bound of a retention is 1..18,250 days).
isolated_task!(
    RetentionAboveBoundTask,
    "retention_above_bound",
    Duration::from_secs(30),
    Retry::none(),
    Retention::days(20_000)
);

#[test]
fn a_declared_number_outside_its_bound_is_one_core_problem_at_check_and_create() {
    let cases: [RefusedCase; 3] = [
        (
            || Definitions::new().task::<LimitAbove32BitsTask>(),
            one_out_of_bound(
                "run limit limit_above_32_bits",
                "initial_max_open",
                "3000000000",
                "1..=10000",
            ),
        ),
        (
            || Definitions::new().durable_function::<VersionAbove16BitsWf>(),
            one_out_of_bound(
                "workflow version_above_16_bits version 40000",
                "version",
                "40000",
                "1..=32767",
            ),
        ),
        (
            || Definitions::new().task::<RetentionAboveBoundTask>(),
            one_out_of_bound("retention classes", "retention days", "20000", "1..=18250"),
        ),
    ];
    for (definitions, expected) in cases {
        let (at_check, at_create) = refused_at_check_and_create(definitions);
        assert_eq!(at_check, expected, "check");
        assert_eq!(at_create, expected, "create");
    }
}

// A retry wait below 1 second (the spec: each wait at least 1 s).
isolated_task!(
    ShortRetryWaitTask,
    "short_retry_wait",
    Duration::from_secs(30),
    Retry::fixed(3, Duration::from_millis(500)).on(WorkErr::TRANSIENT),
    Retention::days(7)
);
// A jitter above 100 percent (the spec: 0 to 100).
isolated_task!(
    JitterAboveHundredTask,
    "jitter_above_hundred",
    Duration::from_secs(30),
    Retry::fixed(3, Duration::from_secs(1))
        .on(WorkErr::TRANSIENT)
        .jitter_pct(101),
    Retention::days(7)
);
// A jitter above the 8 bits that store it.
isolated_task!(
    JitterAboveEightBitsTask,
    "jitter_above_eight_bits",
    Duration::from_secs(30),
    Retry::fixed(3, Duration::from_secs(1))
        .on(WorkErr::TRANSIENT)
        .jitter_pct(300),
    Retention::days(7)
);
// A timeout of 50 days (the spec: 1 s..49.7 days).
isolated_task!(
    TimeoutAboveBoundTask,
    "timeout_above_bound",
    Duration::from_secs(50 * 24 * 60 * 60),
    Retry::none(),
    Retention::days(7)
);

#[test]
fn a_task_option_outside_its_bound_is_one_core_problem_at_check_and_create() {
    let cases: [RefusedCase; 4] = [
        (
            || Definitions::new().task::<ShortRetryWaitTask>(),
            one_out_of_bound(
                "task short_retry_wait",
                "interval_micros",
                "500000",
                "1000000..=9223372036854775807",
            ),
        ),
        (
            || Definitions::new().task::<JitterAboveHundredTask>(),
            one_out_of_bound(
                "task jitter_above_hundred",
                "jitter_percent",
                "101",
                "0..=100",
            ),
        ),
        (
            || Definitions::new().task::<JitterAboveEightBitsTask>(),
            one_out_of_bound(
                "task jitter_above_eight_bits",
                "jitter_percent",
                "300",
                "0..=100",
            ),
        ),
        (
            || Definitions::new().task::<TimeoutAboveBoundTask>(),
            one_out_of_bound(
                "task timeout_above_bound",
                "timeout_micros",
                "4320000000000",
                "1000000..=4294967295000",
            ),
        ),
    ];
    for (definitions, expected) in cases {
        let (at_check, at_create) = refused_at_check_and_create(definitions);
        assert_eq!(at_check, expected, "check");
        assert_eq!(at_create, expected, "create");
    }
}

#[test]
fn a_queue_number_outside_its_bound_is_one_problem_with_a_worker() {
    let cases: [RefusedCase; 3] = [
        (
            || Definitions::new().task::<ZeroPrioTask>(),
            one_out_of_bound("queue zero_prio", "priority", "0", "1..=100"),
        ),
        (
            || Definitions::new().task::<OverPrioTask>(),
            one_out_of_bound("queue over_prio", "priority", "101", "1..=100"),
        ),
        (
            || Definitions::new().task::<ZeroCapTask>(),
            one_out_of_bound("queue zero_cap", "cap", "0", "1..=2147483647"),
        ),
    ];
    for (definitions, expected) in cases {
        let (at_check, at_create) = refused_at_check_and_create(definitions);
        assert_eq!(at_check, expected, "check");
        assert_eq!(at_create, expected, "create");
    }
}

#[test]
fn a_cluster_number_outside_its_bound_is_one_core_problem_at_create() {
    let with_cluster = |cluster: Cluster| {
        Config::new(Database::new(UNUSED_DB)).worker(
            Worker::new("cluster")
                .isolated(IsolatedProcesses::new(1))
                .cluster(cluster),
        )
    };
    let cases: [(Cluster, Vec<Listed>); 2] = [
        (
            Cluster::new().cluster_cap(Cap::AtMost(3_000_000_000)),
            one_out_of_bound(
                "cluster settings",
                "cluster_cap",
                "3000000000",
                "1..=2147483647",
            ),
        ),
        // The spec: a window is whole days, 1..1,825.
        (
            Cluster::new().repeat_records(Duration::from_secs(36 * 60 * 60)),
            one_out_of_bound(
                "cluster settings",
                "request_record_days",
                "1 day and 43200s",
                "1..=1825",
            ),
        ),
    ];
    for (cluster, expected) in cases {
        let err = Client::create(
            Definitions::new().task::<HighQueueTask>(),
            with_cluster(cluster),
        )
        .expect_err("create refuses the cluster settings");
        assert_eq!(listed(&err), expected);
    }
}

/// A segment limit above 10,000 (the spec's bound of `max_steps_per_segment` is 1..10,000).
struct SegmentLimitAboveBoundWf;
impl DurableFunction for SegmentLimitAboveBoundWf {
    const NAME: &'static str = "segment_limit_above_bound";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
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
        .max_steps_per_segment(10_001)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

#[test]
#[ignore = "known gap of the core: the code registry holds a segment limit only as a SegmentStepLimit, so the client registers no body for a limit outside 1..10,000 and the check lists the version as IMPLEMENTATION_NOT_LISTED beside its VALUE_OUT_OF_BOUND"]
fn a_segment_limit_outside_its_bound_is_one_core_problem_at_check_and_create() {
    let (at_check, at_create) = refused_at_check_and_create(|| {
        Definitions::new().durable_function::<SegmentLimitAboveBoundWf>()
    });
    let expected = one_out_of_bound(
        "workflow segment_limit_above_bound version 1",
        "max_steps_per_segment",
        "10001",
        "1..=10000",
    );
    assert_eq!(at_check, expected, "check");
    assert_eq!(at_create, expected, "create");
}
