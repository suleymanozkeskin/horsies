//! Offline tests for configuration compilation, definitions, static checks,
//! run limits, schedules, and graph shape validation.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use chrono_tz::Tz;
use perennial::*;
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
const SIG_KEYED: Signal<String, std::convert::Infallible, MatchKeyRequired> =
    Signal::new("keyed", 8).match_key_required();
const SIG_PING_KEYED: Signal<String, std::convert::Infallible, MatchKeyRequired> =
    Signal::new("ping", 8).match_key_required();
const SIG_PING_16: Signal<String, std::convert::Infallible> = Signal::new("ping", 16);
const PUB_STAGE: PublishedValue<String> = PublishedValue::new("stage");

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
enum WorkErr {
    #[perennial(code = "TRANSIENT")]
    Transient,
    #[perennial(code = "FATAL")]
    Fatal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeyedIn {
    tenant: String,
    id: i64,
}

struct GoodTask;
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
impl Task for HighQueueTask {
    const NAME: &'static str = "high_queue_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(Q_HIGH)
            .cancel_grace(Duration::from_secs(2))
            .output_limit(OutputLimit::AtMostBytes(1_073_741_824))
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct ConflictPrioTask;
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
#[perennial::task]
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
    async fn run(
        _tx: &mut CallerTransaction<'_>,
        _input: (),
    ) -> Result<(), DatabaseStepStop<NoError>> {
        Ok(())
    }
}

/// A task that names only what a definition must name: it uses every default.
struct AllDefaultsTask;
#[perennial::task]
impl Task for AllDefaultsTask {
    const NAME: &'static str = "all_defaults_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// A durable function that names its deadline only: its queue and retention are defaults.
struct AllDefaultsDurable;
impl DurableFunction for AllDefaultsDurable {
    const NAME: &'static str = "all_defaults_durable";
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
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct HookConsumer;
#[perennial::task]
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
    ) -> Result<(), DatabaseStepStop<NoError>> {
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

struct SimpleDurableV2KeyedSignal;
impl DurableFunction for SimpleDurableV2KeyedSignal {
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
        .signal(SIG_PING_KEYED)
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
        let n = g.task("h", HighQueueTask::node_call(()));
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
        .other_target(SelfCycleLimitedWf::definition())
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
        let n = g.task("work", HighQueueTask::node_call(()));
        g.end(&n, AllOf::new().completed(&n))
    }
}

/// A graph whose node names the queue that the graph itself names.
struct NodeOnTheQueueOfTheGraph;
impl Graph for NodeOnTheQueueOfTheGraph {
    const NAME: &'static str = "node_on_the_queue_of_the_graph";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ()).queue(Q_DEFAULT)
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let work = g.task("work", HighQueueTask::node_call(()).queue(Q_DEFAULT));
        g.end(&work, AllOf::new().completed(&work))
    }
}

/// A graph whose node names a queue that no definition names.
struct NodeOnAnUnnamedQueue;
impl Graph for NodeOnAnUnnamedQueue {
    const NAME: &'static str = "node_on_an_unnamed_queue";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ()).queue(Q_DEFAULT)
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let work = g.task(
            "work",
            HighQueueTask::node_call(()).queue(Queue::new("bulk", 10)),
        );
        g.end(&work, AllOf::new().completed(&work))
    }
}

/// A graph with one check input more than the 100 that a check runs.
struct ManyCheckInputsGraph;
impl Graph for ManyCheckInputsGraph {
    const NAME: &'static str = "many_check_inputs";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        let first = GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ());
        (0..100).fold(first, |spec, _| spec.check_input(()))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let n = g.task("work", HighQueueTask::node_call(()));
        g.end(&n, AllOf::new().completed(&n))
    }
}

#[test]
fn a_graph_with_more_than_100_check_inputs_is_refused() {
    let defs = Definitions::new()
        .task::<HighQueueTask>()
        .graph::<ManyCheckInputsGraph>();
    let err = perennial::check(&defs).expect_err("101 check inputs");
    assert!(
        has_code(&err, CheckProblemCode::DefinitionListAboveMaximum),
        "{err:?}"
    );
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
        let a = g.task("same", HighQueueTask::node_call(()));
        let b = g.task("same", HighQueueTask::node_call(()));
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
        let a = g.task("a", HighQueueTask::node_call(()));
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
    let a = g.task("a", HighQueueTask::node_call(()));
    g.end(&a, AllOf::new())
});

bad_graph!(BadGraphEmptyJoinNode, "bad_graph_empty_join_node", |g| {
    let a = g.task("a", HighQueueTask::node_call(()));
    let empty = g.join("j", AllOf::new());
    g.end(&a, AllOf::new().completed(&a).completed(&empty))
});

bad_graph!(BadGraphDependencyTwice, "bad_graph_dependency_twice", |g| {
    let a = g.task("a", HighQueueTask::node_call(()));
    let b = g.task_after(
        "b",
        HighQueueTask::node_call(()),
        AllOf::new().completed(&a).completed(&a),
    );
    g.end(&b, AllOf::new().completed(&b))
});

bad_graph!(BadGraphEndMemberTwice, "bad_graph_end_member_twice", |g| {
    let a = g.task("a", HighQueueTask::node_call(()));
    g.end(&a, AllOf::new().completed(&a).completed(&a))
});

bad_graph!(BadGraphReadsStandIn, "bad_graph_reads_stand_in", |g| {
    let a = g.task("a", HighQueueTask::node_call(()));
    a.value().into_inner();
    g.end(&a, AllOf::new().completed(&a))
});

bad_graph!(BadGraphHugeQuorum, "bad_graph_huge_quorum", |g| {
    let a = g.task("a", HighQueueTask::node_call(()));
    let j = g.join("j", QuorumOf::new(70_000).completed(&a));
    g.end(&a, AllOf::new().completed(&a).completed(&j))
});

bad_graph!(BadGraphDeepJoin, "bad_graph_deep_join", |g| {
    let a = g.task("a", HighQueueTask::node_call(()));
    let deep = (0..20).fold(Join::from(AllOf::new().completed(&a)), |inner, _| {
        AllOf::new().join(inner).into()
    });
    let j = g.join("j", deep);
    g.end(&a, AllOf::new().completed(&a).completed(&j))
});

/// The line of the sleep of `SleepsPastItsDeadline`, written by its builder.
static SLEEP_LINE: AtomicU32 = AtomicU32::new(0);

struct SleepsPastItsDeadline;
impl Graph for SleepsPastItsDeadline {
    const NAME: &'static str = "sleeps_past_its_deadline";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        let deadline = RunDeadline::After(Duration::from_secs(60));
        GraphSpec::new(Execution::Shared, deadline, ()).queue(Q_DEFAULT)
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let work = g.task("work", HighQueueTask::node_call(()));
        SLEEP_LINE.store(line!() + 1, Ordering::SeqCst);
        let nap = g.sleep("nap", Duration::from_secs(7_200));
        g.end(&work, AllOf::new().completed(&work).completed(&nap))
    }
}

/// A graph that waits for a signal with a match key of `KEY_BYTES` bytes.
struct WaitsWithKeyOf<const KEY_BYTES: usize>;
impl<const KEY_BYTES: usize> Graph for WaitsWithKeyOf<KEY_BYTES> {
    const NAME: &'static str = "waits_with_key_of";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        let deadline = RunDeadline::After(Duration::from_secs(3_600));
        GraphSpec::new(Execution::Shared, deadline, ())
            .queue(Q_DEFAULT)
            .signal(SIG_KEYED)
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<()> {
        let work = g.task("work", HighQueueTask::node_call(()));
        let arrival = SIG_KEYED.arrival_matching(&"k".repeat(KEY_BYTES));
        let wait = g.signal_wait("wait", arrival, Duration::from_secs(60));
        g.end(&work, AllOf::new().completed(&work).completed(&wait))
    }
}

struct OneAttemptRetryTask;
#[perennial::task]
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
#[perennial::task]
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
fn codes_and_subjects(err: &perennial::InvalidConfig) -> Vec<(CheckProblemCode, String)> {
    err.problems
        .iter()
        .map(|problem| (problem.code, problem.subject.text.clone()))
        .collect()
}

#[test]
fn each_blueprint_mistake_of_the_builder_has_its_own_code() {
    let cases: [(Definitions, CheckProblemCode); 7] = [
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
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphReadsStandIn>(),
            CheckProblemCode::NodeValueUsedOutsideInput,
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphHugeQuorum>(),
            CheckProblemCode::QuorumAboveDependencyCount,
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<BadGraphDeepJoin>(),
            CheckProblemCode::GraphJoinTreeTooDeep,
        ),
    ];
    for (definitions, code) in cases {
        let err = perennial::check(&definitions).expect_err("the mistake is refused");
        let codes: Vec<CheckProblemCode> =
            err.problems.iter().map(|problem| problem.code).collect();
        assert_eq!(codes, vec![code], "{err:?}");
    }
}

#[test]
fn a_problem_of_a_graph_node_names_the_line_of_the_builder_call_that_made_the_node() {
    let err = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<SleepsPastItsDeadline>(),
    )
    .expect_err("a sleep longer than the deadline is refused");
    assert_eq!(
        codes_and_subjects(&err),
        [(
            CheckProblemCode::SleepLongerThanDeadline,
            "workflow sleeps_past_its_deadline version 1 node nap".to_owned()
        )]
    );
    let ProblemLocation::AtSource(source) = &err.problems[0].location else {
        panic!("a place in the source was expected: {err:?}");
    };
    assert!(source.file.ends_with("config_and_checks.rs"), "{source:?}");
    assert_eq!(source.line, SLEEP_LINE.load(Ordering::SeqCst));
}

#[test]
fn a_graph_wait_with_a_match_key_outside_1_to_255_bytes_is_refused_with_its_code() {
    let check_of = |graph: Definitions| perennial::check(&graph.task::<HighQueueTask>());
    let refused = [
        (0, Definitions::new().graph::<WaitsWithKeyOf<0>>()),
        (256, Definitions::new().graph::<WaitsWithKeyOf<256>>()),
    ];
    for (bytes, graph) in refused {
        let err = check_of(graph).expect_err("no send can have such a key");
        assert_eq!(
            codes_and_subjects(&err),
            [(
                CheckProblemCode::SignalMatchKeySizeOutOfRange,
                "workflow waits_with_key_of version 1".to_owned()
            )],
            "{bytes} bytes"
        );
        let detail = &err.problems[0].detail;
        assert!(detail.contains("the node `wait`"), "{detail}");
        assert!(detail.contains(&format!("{bytes} bytes")), "{detail}");
    }
    check_of(Definitions::new().graph::<WaitsWithKeyOf<255>>()).expect("255 bytes are allowed");
}

#[test]
fn a_retry_policy_outside_2_to_32767_attempts_is_value_out_of_bound_once() {
    let err = perennial::check(&Definitions::new().task::<OneAttemptRetryTask>())
        .expect_err("one attempt is refused");
    assert_eq!(
        codes_and_subjects(&err),
        vec![(
            CheckProblemCode::ValueOutOfBound,
            "task one_attempt_retry_task".to_owned()
        )],
        "{err:?}"
    );
    let err = perennial::check(&Definitions::new().task::<OverMostAttemptsRetryTask>())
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
        let a = g.task("a", HighQueueTask::node_call(()));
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
        let a = g.task("a", HighQueueTask::node_call(()));
        let _orphan = g.task("orphan", HighQueueTask::node_call(()));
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

/// The static input of its node is above the stored value limit of a cluster with the default settings (8 MiB).
struct GraphWithLargeNodeInput;
impl Graph for GraphWithLargeNodeInput {
    const NAME: &'static str = "graph_with_large_node_input";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = ();
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, ())
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<i64> {
        let tenant = "x".repeat(8 * 1024 * 1024);
        let large = g.task("large", GoodTask::node_call(KeyedIn { tenant, id: 1 }));
        g.end(&large, AllOf::new().completed(&large))
    }
}

fn has_code(err: &perennial::InvalidConfig, code: CheckProblemCode) -> bool {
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
        .child_process_start(ChildProcessStart::new(|| Ok(()), Duration::from_secs(5)))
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
            .metrics(MetricsEndpoint::new(9100))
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
        .schedules(
            ScheduleSet::new("test")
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
                )),
        );
    let passed = perennial::check(&defs).expect("valid full definitions should pass check");
    assert_eq!(passed.definitions, 9);
    assert_eq!(passed.builders_run, 1);

    let _client = Client::create(defs, full_worker_config()).expect("full config should create");
}

#[test]
fn the_debug_form_of_the_database_settings_does_not_show_a_password() {
    const URL: &str = "postgresql://app:pass-in-url@127.0.0.1:55433/x?password=pass-in-query";
    let shown = [
        format!("{:?}", Database::new(URL)),
        format!("{:?}", Database::new(UNUSED_DB).pooler_session_url(URL)),
        format!(
            "{:?}",
            AppDatabase::new("shop", URL, RelayWake::ListenOnDatabaseUrl)
        ),
        format!("{:?}", RelayWake::ListenOnSessionUrl(URL.to_owned())),
        format!("{:?}", TestSettings::new(URL)),
    ];
    let with_password: Vec<&String> = shown
        .iter()
        .filter(|text| text.contains("pass-in"))
        .collect();
    assert_eq!(with_password, Vec::<&String>::new());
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
fn a_refused_worker_name_has_the_code_of_its_length_or_of_its_characters() {
    let too_long = "w".repeat(256);
    for (name, code) in [
        ("", CheckProblemCode::NameInvalid),
        (too_long.as_str(), CheckProblemCode::NameInvalid),
        ("my\nworker", CheckProblemCode::NameTextInvalid),
        ("orders\u{85}", CheckProblemCode::NameTextInvalid),
    ] {
        let err = Client::create(
            Definitions::new().task::<HighQueueTask>(),
            Config::new(Database::new(UNUSED_DB))
                .worker(Worker::new(name).isolated(IsolatedProcesses::new(1))),
        )
        .expect_err("no worker start takes this name");
        assert!(has_code(&err, code), "{name:?}: {err:?}");
    }
}

#[test]
fn a_worker_name_is_a_free_text() {
    let longest = "w".repeat(255);
    for name in ["my worker", "-orders", "wörker", longest.as_str()] {
        let created = Client::create(
            Definitions::new().task::<HighQueueTask>(),
            Config::new(Database::new(UNUSED_DB))
                .worker(Worker::new(name).isolated(IsolatedProcesses::new(1))),
        );
        assert!(created.is_ok(), "{name:?}: {:?}", created.err());
    }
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

    // self_stop_after <= beat_interval, listed with a refused claim lease of the same section
    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB)).worker(
            Worker::new("bad-stop-and-lease")
                .isolated(IsolatedProcesses::new(1))
                .beat_interval(Duration::from_secs(30))
                .self_stop_after(Duration::from_secs(30))
                .claim_lease(Duration::from_secs(7_200)),
        ),
    )
    .expect_err("a refused claim lease and a self stop not above the beat must fail");
    assert!(
        has_code(&err, CheckProblemCode::ValueOutOfBound)
            && has_code(&err, CheckProblemCode::SelfStopNotAboveBeatInterval),
        "{err:?}"
    );

    // cluster_cap with prefetch_buffer > 0
    let err = Client::create(
        Definitions::new()
            .task::<HighQueueTask>()
            .cluster(Cluster::new().cluster_cap(Cap::AtMost(4))),
        Config::new(Database::new(UNUSED_DB)).worker(
            Worker::new("bad-cap")
                .isolated(IsolatedProcesses::new(1))
                .prefetch_buffer(2),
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
    assert!(
        has_code(&err, CheckProblemCode::AppDatabaseNameRepeated),
        "{err:?}"
    );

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
    let err = perennial::check(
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
    let err = perennial::check(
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
    let err = perennial::check(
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
    let err = perennial::check(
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
    let err = perennial::check(&Definitions::new().durable_function::<DupSignalAndPubWf>())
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
    let err = perennial::check(
        &Definitions::new()
            .task::<GoodTask>()
            .task::<ConflictPrioTask>(),
    )
    .expect_err("queue priority conflict must fail");
    assert!(
        has_code(&err, CheckProblemCode::QueueNameRepeated),
        "{err:?}"
    );

    let err = perennial::check(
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
        let err = perennial::check(&defs).expect_err("out-of-bound queue must fail");
        assert!(has_code(&err, CheckProblemCode::ValueOutOfBound), "{err:?}");
    }
}

#[test]
fn definitions_refuse_invalid_retry_policies_hooks_limits_and_schedules() {
    let err = perennial::check(&Definitions::new().task::<EmptyRetryCodesTask>())
        .expect_err("empty retry codes must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryPolicyHasNoCodes),
        "{err:?}"
    );

    let err = perennial::check(&Definitions::new().task::<DuplicateRetryCodeTask>())
        .expect_err("duplicate retry code must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryCodeNamedTwice),
        "{err:?}"
    );

    let err = perennial::check(&Definitions::new().task::<UnknownRetryCodeTask>())
        .expect_err("unknown retry code must fail");
    assert!(
        has_code(&err, CheckProblemCode::RetryCodeNotDeclaredByTask),
        "{err:?}"
    );

    let err = perennial::check(&Definitions::new().task::<RetryOnUnhandledMaybeOutcomeTask>())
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
    let err = perennial::check(&Definitions::new().durable_function::<LimitedWaitNoDeadlineWf>())
        .expect_err("wait-limited workflow without deadline must fail");
    assert!(
        has_code(&err, CheckProblemCode::LimitedWorkflowWithoutDeadline),
        "{err:?}"
    );

    // Limited workflow with WhenFull::Refuse and no deadline -> accepted
    perennial::check(&Definitions::new().durable_function::<LimitedRefuseNoDeadlineWf>())
        .expect("refuse-limited workflow without deadline must pass");

    // Self-cycle via other_targets -> RunLimitWaitCycle
    let err = perennial::check(&Definitions::new().durable_function::<SelfCycleLimitedWf>())
        .expect_err("self wait cycle must fail");
    assert!(
        has_code(&err, CheckProblemCode::RunLimitWaitCycle),
        "{err:?}"
    );

    // End hook referencing unlisted task
    let err = perennial::check(&Definitions::new().durable_function::<BadEndHookUnlistedWf>())
        .expect_err("unlisted end hook target must fail");
    assert!(
        has_code(&err, CheckProblemCode::DefinitionReferencedNotListed),
        "{err:?}"
    );

    // End hook referencing database step task
    let err = perennial::check(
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
    let err = perennial::check(
        &Definitions::new().schedules(ScheduleSet::new("test").schedule(Schedule::new(
            "s1",
            HighQueueTask::call(()),
            SchedulePattern::interval(Duration::from_secs(60)),
            Tz::UTC,
            1,
        ))),
    )
    .expect_err("schedule targeting unlisted task must fail");
    assert!(
        has_code(&err, CheckProblemCode::DefinitionReferencedNotListed),
        "{err:?}"
    );

    let err = perennial::check(
        &Definitions::new().task::<HighQueueTask>().schedules(
            ScheduleSet::new("test")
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
        ),
    )
    .expect_err("duplicate schedule name must fail");
    assert!(
        has_code(&err, CheckProblemCode::ScheduleNameRepeated),
        "{err:?}"
    );

    let err = perennial::check(&Definitions::new().task::<HighQueueTask>().schedules(
        ScheduleSet::new("test").schedule(Schedule::new(
            "bad_cron",
            HighQueueTask::call(()),
            SchedulePattern::cron("not a cron"),
            Tz::UTC,
            1,
        )),
    ))
    .expect_err("invalid cron must fail");
    assert!(
        has_code(&err, CheckProblemCode::CronExpressionMalformed),
        "{err:?}"
    );

    // Database step task alone passes check
    perennial::check(&Definitions::new().database_step_task::<DbStepTask>())
        .expect("database step task should pass check");
}

#[test]
fn graph_static_checks_catch_duplicate_node_quorum_sink_and_panic() {
    let err = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphDupNode>(),
    )
    .expect_err("duplicate node id must fail");
    assert!(has_code(&err, CheckProblemCode::NodeIdRepeated), "{err:?}");

    let err = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphQuorumZero>(),
    )
    .expect_err("quorum 0 must fail");
    assert!(
        has_code(&err, CheckProblemCode::QuorumNotAboveZero),
        "{err:?}"
    );

    let err = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphQuorumTooHigh>(),
    )
    .expect_err("quorum > deps must fail");
    assert!(
        has_code(&err, CheckProblemCode::QuorumAboveDependencyCount),
        "{err:?}"
    );

    let err = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<BadGraphSinkNotInEndJoin>(),
    )
    .expect_err("orphan sink node must fail");
    assert!(
        has_code(&err, CheckProblemCode::SinkNodeNotInEndJoin),
        "{err:?}"
    );

    let err = perennial::check(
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

#[test]
fn a_node_input_above_the_stored_value_limit_has_its_own_code_and_is_no_builder_that_raised() {
    let err = perennial::check(
        &Definitions::new()
            .task::<GoodTask>()
            .graph::<GraphWithLargeNodeInput>(),
    )
    .expect_err("the node input is above the stored value limit");
    assert!(
        has_code(&err, CheckProblemCode::NodeInputTooLarge),
        "{err:?}"
    );
    assert!(
        !has_code(&err, CheckProblemCode::GraphBuilderRaisedOnCheckInput),
        "{err:?}"
    );
}

/// A graph that starts the graph `$child` with its own input and no wait.
macro_rules! graph_that_starts {
    ($name:ident, $text:literal, $child:ident) => {
        struct $name;
        impl Graph for $name {
            const NAME: &'static str = $text;
            const VERSION: u16 = 1;
            const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
            type Input = i64;
            type Output = ();
            fn spec() -> GraphSpec<Self> {
                GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
                    .queue(Q_DEFAULT)
                    .retention(Retention::days(7))
            }
            fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<()> {
                let child = g.child("child", $child::child_call(input));
                g.end(&child, AllOf::new().completed(&child))
            }
        }
    };
}

graph_that_starts!(StartsRight, "starts_right", StartsLeft);
graph_that_starts!(StartsLeft, "starts_left", StartsRight);

#[test]
fn two_graphs_that_start_each_other_with_no_wait_cannot_end_from_each_check_input() {
    let definitions = Definitions::new()
        .graph::<StartsLeft>()
        .graph::<StartsRight>();
    let err = perennial::check(&definitions).expect_err("child graphs with no end must fail check");
    let mut listed = codes_and_subjects(&err);
    listed.sort_by(|left, right| left.1.cmp(&right.1));
    let expected = ["starts_left", "starts_right"].map(|graph| {
        (
            CheckProblemCode::ChildNestingCannotEnd,
            format!("workflow {graph} version 1 check input 0"),
        )
    });
    assert_eq!(listed, expected, "{err:?}");
}

/// A graph that starts itself with one less, until zero.
struct CountsDown;
impl Graph for CountsDown {
    const NAME: &'static str = "counts_down";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = i64;
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 3)
            .queue(Q_DEFAULT)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<()> {
        if input == 0 {
            let work = g.task("work", HighQueueTask::node_call(()));
            return g.end(&work, AllOf::new().completed(&work));
        }
        let below = g.child("below", CountsDown::child_call(input - 1));
        g.end(&below, AllOf::new().completed(&below))
    }
}

#[test]
fn a_graph_that_starts_itself_until_its_input_says_stop_passes() {
    perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<CountsDown>(),
    )
    .expect("the input ends the nesting");
}

struct MisspelledKeyTask;
#[perennial::task]
impl Task for MisspelledKeyTask {
    const NAME: &'static str = "misspelled_key_task";
    type Input = KeyedIn;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .run_limit(LIMIT_REFUSE.per_key("tennant"))
    }
    async fn run(_attempt: Attempt, _input: KeyedIn) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct KeyOfAWholeNumberGraph;
impl Graph for KeyOfAWholeNumberGraph {
    const NAME: &'static str = "key_of_a_whole_number_graph";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = i64;
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 3)
            .queue(Q_DEFAULT)
            .run_limit(LIMIT_REFUSE.per_key("id"))
    }
    fn build(g: &mut GraphBuilder, _input: i64) -> GraphEnd<()> {
        let work = g.task("work", HighQueueTask::node_call(()));
        g.end(&work, AllOf::new().completed(&work))
    }
}

#[test]
fn a_run_limit_whose_key_field_is_no_member_of_the_input_is_refused_with_the_members() {
    let cases = [
        (
            Definitions::new().task::<MisspelledKeyTask>(),
            "task misspelled_key_task",
            "it has tenant, id",
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<KeyOfAWholeNumberGraph>(),
            "workflow key_of_a_whole_number_graph version 1",
            "it has no fields",
        ),
    ];
    for (definitions, subject, members) in cases {
        let err = perennial::check(&definitions).expect_err("the key field is refused");
        assert_eq!(
            codes_and_subjects(&err),
            [(
                CheckProblemCode::RunLimitKeyOfAnotherInput,
                subject.to_owned()
            )],
            "{err:?}"
        );
        assert!(err.problems[0].detail.ends_with(members), "{err:?}");
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FractionKeyIn {
    weight: f64,
    tenant: Option<String>,
}

struct FractionKeyTask;
#[perennial::task]
impl Task for FractionKeyTask {
    const NAME: &'static str = "fraction_key_task";
    type Input = FractionKeyIn;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q_DEFAULT)
            .run_limit(LIMIT_REFUSE.per_key("weight"))
    }
    async fn run(_attempt: Attempt, _input: FractionKeyIn) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct OptionalKeyGraph;
impl Graph for OptionalKeyGraph {
    const NAME: &'static str = "optional_key_graph";
    const VERSION: u16 = 1;
    const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
    type Input = FractionKeyIn;
    type Output = ();
    fn spec() -> GraphSpec<Self> {
        let check_input = FractionKeyIn {
            weight: 1.5,
            tenant: Some("a".to_owned()),
        };
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, check_input)
            .queue(Q_DEFAULT)
            .run_limit(LIMIT_REFUSE.per_key("tenant"))
    }
    fn build(g: &mut GraphBuilder, _input: FractionKeyIn) -> GraphEnd<()> {
        let work = g.task("work", HighQueueTask::node_call(()));
        g.end(&work, AllOf::new().completed(&work))
    }
}

#[test]
fn a_run_limit_whose_key_field_gives_no_text_and_no_integer_is_refused_with_the_cause() {
    let cases = [
        (
            Definitions::new().task::<FractionKeyTask>(),
            "task fraction_key_task",
            "a number with a fraction",
        ),
        (
            Definitions::new()
                .task::<HighQueueTask>()
                .graph::<OptionalKeyGraph>(),
            "workflow optional_key_graph version 1",
            "it is optional",
        ),
    ];
    for (definitions, subject, cause) in cases {
        let err = perennial::check(&definitions).expect_err("the key field is refused");
        assert_eq!(
            codes_and_subjects(&err),
            [(
                CheckProblemCode::RunLimitKeyFieldNotTextOrInteger,
                subject.to_owned()
            )],
            "{err:?}"
        );
        assert!(err.problems[0].detail.contains(cause), "{err:?}");
    }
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
    let err = perennial::check(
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
fn a_zero_give_up_after_is_one_try_and_is_accepted_by_the_config_and_by_with_give_up_after() {
    let defs = Definitions::new().task::<HighQueueTask>();
    let client = Client::create(
        defs,
        Config::new(Database::new(UNUSED_DB)).give_up_after(Duration::ZERO),
    )
    .expect("a zero give_up_after is a valid config");
    let one_try = client.with_give_up_after(Duration::ZERO).expect("one try");
    let longer = one_try.with_give_up_after(Duration::from_secs(1));
    assert!(longer.is_ok(), "{longer:?}");
}

/// The setting has two forms, and each value has one answer.
#[test]
fn a_bound_that_the_config_refuses_is_refused_by_with_give_up_after_with_the_same_problem() {
    let of_the_config = |bound: Duration| {
        let config = Config::new(Database::new(UNUSED_DB)).give_up_after(bound);
        Client::create(Definitions::new(), config)
    };
    let client = Client::create(Definitions::new(), Config::new(Database::new(UNUSED_DB)))
        .expect("the default bound");
    for (bound, code) in [
        (
            Duration::new(1, 1_500),
            CheckProblemCode::DurationNotWholeMicroseconds,
        ),
        (
            Duration::from_secs(u64::MAX),
            CheckProblemCode::ValueOutOfBound,
        ),
    ] {
        let of_the_method = client
            .with_give_up_after(bound)
            .expect_err("the method refuses");
        let of_the_config = of_the_config(bound).expect_err("the config refuses");
        assert_eq!(of_the_method.problems, of_the_config.problems);
        assert_eq!(of_the_method.problems.len(), 1);
        assert_eq!(of_the_method.problems[0].code, code);
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Pool size, empty definitions, refusal order, seats and cancel grace
// ---------------------------------------------------------------------------------------------------------------------

macro_rules! unknown_retry_code_task {
    ($name:ident, $text:literal) => {
        struct $name;
        #[perennial::task]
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
        #[perennial::task]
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
// The largest cancel grace that a definition may name: `i64::MAX` microseconds (the stored form is whole microseconds
// in a signed 64-bit number; the check's bound of `cancel_grace_micros` is 1 to 9,223,372,036,854,775,807).
isolated_grace_task!(
    LargestGraceTask,
    "largest_grace",
    Duration::from_micros(i64::MAX as u64)
);
// One microsecond above the largest.
isolated_grace_task!(
    PastLargestGraceTask,
    "past_largest_grace",
    Duration::from_micros(i64::MAX as u64 + 1)
);
// `i64::MAX` milliseconds: 1,000 times the largest.
isolated_grace_task!(
    LargestInMillisecondsGraceTask,
    "largest_in_milliseconds_grace",
    Duration::from_millis(i64::MAX as u64)
);

struct BlockingSharedWithGraceTask;
#[perennial::task]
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
    let passed = perennial::check(&Definitions::new()).expect("an empty definitions passes");
    assert_eq!(passed.definitions, 0);
    assert_eq!(passed.builders_run, 0);
    assert!(passed.findings.is_empty(), "{:?}", passed.findings);

    let err = perennial::check(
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
    assert_send_sync::<perennial::blocking::Client>();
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
    // (c) a cancel grace on a blocking shared task: one problem of the core, at create and at check.
    let expected = vec![(
        CheckProblemCode::CancelGraceOnBlockingSharedTask,
        "task blocking_shared_with_grace".to_owned(),
        "`cancel_grace_micros` is 2000000; a blocking task of the shared mode runs on a thread seat, which cannot \
         be cancelled, and takes no cancel grace"
            .to_owned(),
    )];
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
    assert_eq!(listed(&err), expected, "{err:?}");
    let err = perennial::check(&Definitions::new().blocking_task::<BlockingSharedWithGraceTask>())
        .expect_err("a thread seat cannot be cancelled");
    assert_eq!(listed(&err), expected, "{err:?}");
}

#[test]
fn a_zero_cancel_grace_of_an_isolated_task_is_refused_with_its_own_code() {
    let err = Client::create(
        Definitions::new().task::<ZeroGraceTask>(),
        isolated_only_worker(),
    )
    .expect_err("a zero cancel grace must fail");
    assert_eq!(
        listed(&err),
        vec![(
            CheckProblemCode::DurationNotAboveZero,
            "task zero_grace".to_owned(),
            "`cancel_grace_micros` is 0; a duration is above zero".to_owned(),
        )],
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
fn the_largest_cancel_grace_of_an_isolated_task_is_accepted() {
    Client::create(
        Definitions::new().task::<LargestGraceTask>(),
        isolated_only_worker(),
    )
    .expect("the largest cancel grace is accepted");
}

#[test]
fn a_cancel_grace_above_the_largest_is_one_value_out_of_bound_problem_with_the_bound_in_its_text() {
    for (task, micros) in [
        (
            Definitions::new().task::<PastLargestGraceTask>(),
            "9223372036854775808",
        ),
        (
            Definitions::new().task::<LargestInMillisecondsGraceTask>(),
            "9223372036854775807000",
        ),
    ] {
        let err = Client::create(task, isolated_only_worker())
            .expect_err("a cancel grace above the bound must fail");
        let problems = listed(&err);
        assert_eq!(problems.len(), 1, "{err:?}");
        assert_eq!(problems[0].0, CheckProblemCode::ValueOutOfBound, "{err:?}");
        assert_eq!(
            problems[0].2,
            format!("`cancel_grace_micros` is {micros}; the bound is 1..=9223372036854775807"),
            "{err:?}"
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
enum NamesABuiltInCode {
    #[perennial(code = "TASK_TIMEOUT")]
    Timeout,
}

struct NamesABuiltInCodeTask;
#[perennial::task]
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
    let err = perennial::check(&Definitions::new().task::<NamesABuiltInCodeTask>())
        .expect_err("a declared code equal to a built-in code must fail");
    assert!(
        has_code(&err, CheckProblemCode::ErrorCodeReserved),
        "{err:?}"
    );
}

// ---------------------------------------------------------------------------------------------------------------------
// Declared numbers: the core's check owns the bound of every number, and a number outside it is one problem with the
// core's text. The bounds are the spec's (`spec/model/definitions.toml`); the text is the check's form
// "`<field>` is <number>; the bound is <minimum>..=<maximum>".
// ---------------------------------------------------------------------------------------------------------------------

/// One problem as the test compares it: its code, its subject and its detail.
type Listed = (CheckProblemCode, String, String);

/// Definitions that the check refuses, with the problems that it lists.
type RefusedCase = (fn() -> Definitions, Vec<Listed>);

fn listed(err: &perennial::InvalidConfig) -> Vec<Listed> {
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

/// The problems of `definitions` at `perennial::check` and at `Client::create` with a worker.
fn refused_at_check_and_create(
    definitions: impl Fn() -> Definitions,
) -> (Vec<Listed>, Vec<Listed>) {
    let at_check = perennial::check(&definitions()).expect_err("the check refuses the definitions");
    let at_create = Client::create(definitions(), worker_with_every_seat())
        .expect_err("create refuses the definitions");
    (listed(&at_check), listed(&at_create))
}

macro_rules! isolated_task {
    ($name:ident, $text:literal, $timeout:expr, $retry:expr, $retention:expr) => {
        struct $name;
        #[perennial::task]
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
#[perennial::task]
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
            vec![(
                CheckProblemCode::ValueOutOfBound,
                "retention classes".to_owned(),
                "`retention days` is 20000; the bound is 1..=18250".to_owned(),
            )],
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
fn a_cluster_number_outside_its_bound_is_one_core_problem_at_check_and_at_create() {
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
        // The spec: a window is whole days, 1..1,825; 36 hours is 1.5 days.
        (
            Cluster::new().repeat_records(Duration::from_secs(36 * 60 * 60)),
            vec![(
                CheckProblemCode::DurationNotWholeDays,
                "cluster settings".to_owned(),
                "`request_record_days` is 1.5; a duration is a whole number of days".to_owned(),
            )],
        ),
    ];
    for (cluster, expected) in cases {
        let (at_check, at_create) = refused_at_check_and_create(|| {
            Definitions::new()
                .task::<HighQueueTask>()
                .cluster(cluster.clone())
        });
        assert_eq!(at_check, expected, "check");
        assert_eq!(at_create, expected, "create");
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

// ---------------------------------------------------------------------------------------------------------------------
// One cause, one code: the core's check owns every repeated name, the workflow merge, every duration and every
// schedule pattern; this client sends each declaration as given and reports none of these problems itself. The
// expected problems are the core's: its codes (spec `spec/model/catalog.toml`), its subjects and its texts
// (`core/src/check/rules/names.rs`, `parse.rs`, `parse_task.rs`, `core/model/src/core/schedule_times.rs`), in the
// order of the catalog, then subject.
// ---------------------------------------------------------------------------------------------------------------------

fn repeated(code: CheckProblemCode, subject: &str, name: &str) -> Listed {
    (
        code,
        subject.to_owned(),
        format!("`{name}` is declared more than once"),
    )
}

/// The problems of `definitions` at `perennial::check` and at `Client::create` are both `expected`.
fn refused_with(definitions: fn() -> Definitions, expected: &[Listed]) {
    let (at_check, at_create) = refused_at_check_and_create(definitions);
    assert_eq!(at_check, expected, "check");
    assert_eq!(at_create, expected, "create");
}

fn durable_and_graph_under_one_name() -> Definitions {
    Definitions::new()
        .task::<HighQueueTask>()
        .durable_function::<SimpleDurableV1>()
        .graph::<SimpleDurableAsGraph>()
}

fn form_mismatch_of_version_2() -> Listed {
    (
        CheckProblemCode::WorkflowFormMismatch,
        "workflow simple_durable version 2".to_owned(),
        "the workflow is a DurableFunction and the version is a Graph".to_owned(),
    )
}

#[test]
fn a_workflow_name_under_two_forms_is_one_workflow_form_mismatch_of_the_core() {
    let (at_check, at_create) = refused_at_check_and_create(durable_and_graph_under_one_name);
    for listed in [at_check, at_create] {
        let mismatches: Vec<&Listed> = listed
            .iter()
            .filter(|(code, _, _)| *code == CheckProblemCode::WorkflowFormMismatch)
            .collect();
        assert_eq!(
            mismatches,
            vec![&form_mismatch_of_version_2()],
            "{listed:?}"
        );
    }
}

#[test]
fn a_workflow_name_under_two_forms_is_one_core_problem() {
    refused_with(
        durable_and_graph_under_one_name,
        &[form_mismatch_of_version_2()],
    );
}

#[test]
fn a_signal_with_two_buffer_limits_on_two_versions_is_one_core_conflict() {
    refused_with(
        || {
            Definitions::new()
                .durable_function::<SimpleDurableV1>()
                .durable_function::<SimpleDurableV2ConflictSignal>()
        },
        &[(
            CheckProblemCode::SignalBufferLimitConflict,
            "workflow simple_durable".to_owned(),
            "signal `ping` is declared with the buffer limits [8, 16]".to_owned(),
        )],
    );
}

#[test]
fn a_signal_with_two_match_key_rules_on_two_versions_is_one_core_conflict() {
    refused_with(
        || {
            Definitions::new()
                .durable_function::<SimpleDurableV1>()
                .durable_function::<SimpleDurableV2KeyedSignal>()
        },
        &[(
            CheckProblemCode::SignalMatchKeyRuleConflict,
            "workflow simple_durable".to_owned(),
            "signal `ping` is declared with the match key rules [NOT_TAKEN, REQUIRED]".to_owned(),
        )],
    );
}

#[test]
fn a_signal_and_a_published_name_listed_twice_on_one_version_are_each_one_core_problem() {
    refused_with(
        || Definitions::new().durable_function::<DupSignalAndPubWf>(),
        &[
            repeated(
                CheckProblemCode::SignalNameRepeated,
                "workflow dup_signal_and_pub version 1",
                "ping",
            ),
            repeated(
                CheckProblemCode::PublishedValueNameRepeated,
                "workflow dup_signal_and_pub",
                "stage",
            ),
        ],
    );
}

/// Version 2 of `simple_durable` with the signal and the published value of version 1, each listed once.
struct SimpleDurableV2SameSignalAndValue;
impl DurableFunction for SimpleDurableV2SameSignalAndValue {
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
        .signal(SIG_PING)
        .publish(PUB_STAGE)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

#[test]
fn two_versions_that_each_list_a_signal_and_a_published_name_once_pass() {
    perennial::check(
        &Definitions::new()
            .durable_function::<SimpleDurableV1>()
            .durable_function::<SimpleDurableV2SameSignalAndValue>(),
    )
    .expect("one signal limit and one published name over two versions");
}

#[test]
fn a_task_declared_twice_is_one_core_problem() {
    refused_with(
        || {
            Definitions::new()
                .task::<GoodTask>()
                .task::<GoodTaskDupName>()
        },
        &[repeated(
            CheckProblemCode::TaskNameRepeated,
            "tasks",
            "good_task",
        )],
    );
}

struct DbStepTaskDupName;
impl DatabaseStepTask for DbStepTaskDupName {
    const NAME: &'static str = "db_step_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(5))
    }
    async fn run(
        _tx: &mut CallerTransaction<'_>,
        _input: (),
    ) -> Result<(), DatabaseStepStop<NoError>> {
        Ok(())
    }
}

#[test]
fn a_database_step_task_declared_twice_is_one_core_problem() {
    refused_with(
        || {
            // A queued task gives the worker of `create` a queue to serve.
            Definitions::new()
                .task::<HighQueueTask>()
                .database_step_task::<DbStepTask>()
                .database_step_task::<DbStepTaskDupName>()
        },
        &[repeated(
            CheckProblemCode::TaskNameRepeated,
            "tasks",
            "db_step_task",
        )],
    );
}

// A task whose name is empty: the registry of bodies refuses the name and registers nothing under it.
isolated_task!(
    EmptyNameTask,
    "",
    Duration::from_secs(30),
    Retry::none(),
    Retention::days(7)
);

#[test]
fn a_task_with_an_empty_name_is_one_name_problem_of_the_core() {
    refused_with(
        || Definitions::new().task::<EmptyNameTask>(),
        &[(
            CheckProblemCode::NameInvalid,
            "task ".to_owned(),
            "a name is 1 to 255 bytes; the name `` has 0 bytes".to_owned(),
        )],
    );
}

// A second task on the queue `default` of `Q_DEFAULT`, with the same settings.
isolated_task!(
    SecondDefaultQueueTask,
    "second_default_queue",
    Duration::from_secs(30),
    Retry::none(),
    Retention::days(7)
);

#[test]
fn a_queue_declared_with_two_settings_is_one_core_problem_and_the_same_settings_pass() {
    refused_with(
        || {
            Definitions::new()
                .task::<GoodTask>()
                .task::<ConflictPrioTask>()
        },
        &[repeated(
            CheckProblemCode::QueueNameRepeated,
            "queues",
            "default",
        )],
    );
    perennial::check(
        &Definitions::new()
            .task::<GoodTask>()
            .task::<SecondDefaultQueueTask>(),
    )
    .expect("one queue declared twice with the same settings is one queue");
}

const SHARED_LIMIT_OF_TWO: RunLimit = RunLimit::new("shared_limit", 2, WhenFull::Refuse);
const SHARED_LIMIT_OF_THREE: RunLimit = RunLimit::new("shared_limit", 3, WhenFull::Refuse);

macro_rules! limited_task {
    ($name:ident, $text:literal, $limit:expr) => {
        struct $name;
        #[perennial::task]
        impl Task for $name {
            const NAME: &'static str = $text;
            type Input = ();
            type Output = ();
            type Error = NoError;
            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
                    .queue(Q_DEFAULT)
                    .retry(Retry::none())
                    .retention(Retention::days(7))
                    .run_limit($limit)
            }
            async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
                Ok(())
            }
        }
    };
}

limited_task!(LimitOfTwoTask, "limit_of_two", SHARED_LIMIT_OF_TWO);
limited_task!(
    SecondLimitOfTwoTask,
    "second_limit_of_two",
    SHARED_LIMIT_OF_TWO
);
limited_task!(LimitOfThreeTask, "limit_of_three", SHARED_LIMIT_OF_THREE);

#[test]
fn a_run_limit_declared_with_two_settings_is_one_core_problem_and_the_same_settings_pass() {
    refused_with(
        || {
            Definitions::new()
                .task::<LimitOfTwoTask>()
                .task::<LimitOfThreeTask>()
        },
        &[repeated(
            CheckProblemCode::RunLimitNameRepeated,
            "run limits",
            "shared_limit",
        )],
    );
    perennial::check(
        &Definitions::new()
            .task::<LimitOfTwoTask>()
            .task::<SecondLimitOfTwoTask>(),
    )
    .expect("one run limit declared twice with the same settings is one run limit");
}

fn schedule_of(name: &'static str, pattern: SchedulePattern) -> Definitions {
    Definitions::new()
        .task::<HighQueueTask>()
        .schedules(ScheduleSet::new("test").schedule(Schedule::new(
            name,
            HighQueueTask::call(()),
            pattern,
            Tz::UTC,
            1,
        )))
}

#[test]
fn a_refused_schedule_pattern_is_the_core_code_of_its_cause() {
    refused_with(
        || schedule_of("bad_cron", SchedulePattern::cron("not a cron")),
        &[(
            CheckProblemCode::CronExpressionMalformed,
            "schedule bad_cron".to_owned(),
            "invalid schedule pattern: expected 5 whitespace-separated cron fields, got 3"
                .to_owned(),
        )],
    );
    refused_with(
        || {
            schedule_of(
                "fraction_interval",
                SchedulePattern::interval(Duration::from_millis(1_500)),
            )
        },
        &[(
            CheckProblemCode::DurationNotWholeSeconds,
            "schedule fraction_interval".to_owned(),
            "invalid schedule pattern: IntervalSchedule every 'PT1.5S' has a fraction: give whole seconds"
                .to_owned(),
        )],
    );
}

#[test]
fn a_schedule_option_that_its_target_does_not_take_is_one_problem_per_schedule() {
    let definitions = || {
        Definitions::new()
            .task::<HighQueueTask>()
            .durable_function::<SimpleDurableV1>()
            .schedules(
                ScheduleSet::new("test")
                    .schedule(Schedule::new(
                        "task_call_option",
                        HighQueueTask::call(()).priority(3),
                        SchedulePattern::interval(Duration::from_secs(60)),
                        Tz::UTC,
                        1,
                    ))
                    .schedule(
                        Schedule::new(
                            "workflow_options",
                            SimpleDurableV1::call(()),
                            SchedulePattern::interval(Duration::from_secs(60)),
                            Tz::UTC,
                            1,
                        )
                        .start_within(Duration::from_secs(60))
                        .priority(2),
                    ),
            )
    };
    let (at_check, at_create) = refused_at_check_and_create(definitions);
    for listed in [at_check, at_create] {
        let codes_and_subjects: Vec<(CheckProblemCode, String)> = listed
            .iter()
            .map(|(code, subject, _detail)| (*code, subject.clone()))
            .collect();
        assert_eq!(
            codes_and_subjects,
            vec![
                (
                    CheckProblemCode::ScheduleOptionNotForTarget,
                    "schedule task_call_option".to_owned(),
                ),
                (
                    CheckProblemCode::ScheduleOptionNotForTarget,
                    "schedule workflow_options".to_owned(),
                ),
            ],
            "{listed:?}"
        );
        assert!(listed[0].2.contains("priority"), "{listed:?}");
        assert!(
            listed[1].2.contains("start_within") && listed[1].2.contains("priority"),
            "{listed:?}"
        );
    }
}

// A timeout, a retry wait and a cancel grace with a part below one microsecond: the core receives each as the decimal
// number of its microseconds (three digits of nanoseconds).
isolated_task!(
    SubMicrosecondTimeoutTask,
    "sub_microsecond_timeout",
    Duration::new(30, 500),
    Retry::none(),
    Retention::days(7)
);
isolated_task!(
    SubMicrosecondRetryWaitTask,
    "sub_microsecond_retry_wait",
    Duration::from_secs(30),
    Retry::fixed(3, Duration::new(1, 1)).on(WorkErr::TRANSIENT),
    Retention::days(7)
);
isolated_grace_task!(
    SubMicrosecondGraceTask,
    "sub_microsecond_grace",
    Duration::new(2, 7)
);

fn not_whole_microseconds(subject: &str, field: &str, number: &str) -> Vec<Listed> {
    vec![(
        CheckProblemCode::DurationNotWholeMicroseconds,
        subject.to_owned(),
        format!("`{field}` is {number}; a duration is a whole number of microseconds"),
    )]
}

#[test]
fn a_duration_with_a_part_below_a_microsecond_is_one_core_problem() {
    let cases: [RefusedCase; 3] = [
        (
            || Definitions::new().task::<SubMicrosecondTimeoutTask>(),
            not_whole_microseconds(
                "task sub_microsecond_timeout",
                "timeout_micros",
                "30000000.500",
            ),
        ),
        (
            || Definitions::new().task::<SubMicrosecondRetryWaitTask>(),
            not_whole_microseconds(
                "task sub_microsecond_retry_wait",
                "interval_micros",
                "1000000.001",
            ),
        ),
        (
            || Definitions::new().task::<SubMicrosecondGraceTask>(),
            not_whole_microseconds(
                "task sub_microsecond_grace",
                "cancel_grace_micros",
                "2000000.007",
            ),
        ),
    ];
    for (definitions, expected) in cases {
        refused_with(definitions, &expected);
    }
}

#[test]
fn a_relay_poll_interval_with_a_part_below_a_microsecond_is_duration_not_whole_microseconds() {
    let err = Client::create(
        Definitions::new().task::<HighQueueTask>(),
        Config::new(Database::new(UNUSED_DB)).app_database(AppDatabase::new(
            "submicro",
            APP_DB_URL,
            RelayWake::Poll(Duration::new(1, 1_500)),
        )),
    )
    .expect_err("a sub-microsecond relay poll interval must fail");
    assert!(
        has_code(&err, CheckProblemCode::DurationNotWholeMicroseconds),
        "{err:?}"
    );
}

/// A durable function that runs a task as a step.
struct RunsHighQueueTask;
#[perennial::workflow]
impl DurableFunction for RunsHighQueueTask {
    const NAME: &'static str = "runs_high_queue_task";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        ctx.run_step(HighQueueTask::step_call(())).await?;
        Ok(())
    }
}

/// A durable function that sends a task and starts another function.
struct SendsHighQueueTask;
#[perennial::workflow]
impl DurableFunction for SendsHighQueueTask {
    const NAME: &'static str = "sends_high_queue_task";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        ctx.send(HighQueueTask::call(())).await?;
        ctx.start(RunsHighQueueTask::call(())).await?;
        Ok(())
    }
}

#[test]
fn a_send_and_a_start_of_an_unlisted_definition_are_refused_and_of_a_listed_one_are_not() {
    let err = perennial::check(&Definitions::new().durable_function::<SendsHighQueueTask>())
        .expect_err("the sent task and the started function are not listed");
    for name in ["high_queue_task", "runs_high_queue_task"] {
        assert!(
            codes_that_name(&err, &format!("`{name}`"))
                == vec![CheckProblemCode::SentRunNotInDefinitions],
            "{name}: {err:?}"
        );
    }
    let _passed = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .durable_function::<RunsHighQueueTask>()
            .durable_function::<SendsHighQueueTask>(),
    )
    .expect("each target is listed");
}

#[test]
fn a_node_queue_that_no_definition_names_is_refused_and_a_named_one_is_not() {
    let err = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<NodeOnAnUnnamedQueue>(),
    )
    .expect_err("no definition names the queue of the node");
    assert_eq!(
        codes_that_name(&err, "`bulk`"),
        vec![CheckProblemCode::NodeQueueNotInDefinitions],
        "{err:?}"
    );
    let _passed = perennial::check(
        &Definitions::new()
            .task::<HighQueueTask>()
            .graph::<NodeOnTheQueueOfTheGraph>(),
    )
    .expect("the graph names the queue of its node");
}

/// The codes of the problems that name `text` in their detail.
fn codes_that_name(err: &InvalidConfig, text: &str) -> Vec<CheckProblemCode> {
    err.problems
        .iter()
        .filter(|problem| problem.detail.contains(text))
        .map(|problem| problem.code)
        .collect()
}

#[test]
fn a_step_call_and_a_graph_node_of_an_unlisted_task_have_their_own_codes() {
    let of_a_call = perennial::check(&Definitions::new().durable_function::<RunsHighQueueTask>())
        .expect_err("the task of the step is not listed");
    assert_eq!(
        codes_that_name(&of_a_call, "high_queue_task"),
        vec![CheckProblemCode::StepCallNotInDefinitions],
        "{of_a_call:?}"
    );
    let of_a_node = perennial::check(&Definitions::new().graph::<LimitedGraphOk>())
        .expect_err("the task of the node is not listed");
    assert_eq!(
        codes_that_name(&of_a_node, "high_queue_task"),
        vec![CheckProblemCode::NodeDefinitionNotInDefinitions],
        "{of_a_node:?}"
    );
}

#[test]
fn a_schedule_of_an_unlisted_target_reports_its_code_and_its_other_problems() {
    let bad_pattern = perennial::check(&Definitions::new().schedules(
        ScheduleSet::new("test").schedule(Schedule::new(
            "unlisted_bad_pattern",
            HighQueueTask::call(()),
            SchedulePattern::cron("not a cron"),
            Tz::UTC,
            1,
        )),
    ))
    .expect_err("the unlisted target and the bad pattern are both refused");
    assert!(
        has_code(
            &bad_pattern,
            CheckProblemCode::DefinitionReferencedNotListed
        ) && has_code(&bad_pattern, CheckProblemCode::CronExpressionMalformed),
        "{bad_pattern:?}"
    );
    let bad_catch_up = perennial::check(&Definitions::new().schedules(
        ScheduleSet::new("test").schedule(Schedule::new(
            "unlisted_catch_up",
            HighQueueTask::call(()),
            SchedulePattern::interval(Duration::from_secs(60)),
            Tz::UTC,
            0,
        )),
    ))
    .expect_err("the unlisted target and catch_up 0 are both refused");
    assert!(
        has_code(
            &bad_catch_up,
            CheckProblemCode::DefinitionReferencedNotListed
        ) && has_code(&bad_catch_up, CheckProblemCode::ValueOutOfBound),
        "{bad_catch_up:?}"
    );
}

#[test]
fn the_caller_transaction_adapter_docs_name_only_the_transaction_type() {
    let page = include_str!("../.agents/skills/perennial/tasks.md");
    let line = page
        .lines()
        .find(|line| line.starts_with("The adapters are Cargo features:"))
        .expect("the caller transaction page lists the adapters");
    assert_eq!(
        line,
        "The adapters are Cargo features: `tokio-postgres` (for `tokio_postgres::Transaction`) and `sqlx` (for `sqlx::Transaction`)."
    );
}

fn used_of(passed: &CheckPassed, subject: &str) -> Vec<(DefaultedOption, String)> {
    passed
        .defaults
        .iter()
        .find(|definition| definition.subject.text == subject)
        .map(|definition| {
            definition
                .used
                .iter()
                .map(|used| (used.option, used.value.clone()))
                .collect()
        })
        .unwrap_or_default()
}

fn default_of(option: DefaultedOption, value: &str) -> (DefaultedOption, String) {
    (option, value.to_owned())
}

#[test]
fn check_lists_every_default_that_a_definition_uses() {
    let defs = Definitions::new()
        .task::<AllDefaultsTask>()
        .task::<HighQueueTask>()
        .database_step_task::<DbStepTask>()
        .durable_function::<AllDefaultsDurable>();
    let passed = perennial::check(&defs).expect("the definitions pass the check");
    assert_eq!(
        used_of(&passed, "task all_defaults_task"),
        vec![
            default_of(DefaultedOption::Queue, "default (priority 50)"),
            default_of(DefaultedOption::Retry, "none (at most one attempt)"),
            default_of(DefaultedOption::Retention, "7 days"),
            default_of(DefaultedOption::CancelGrace, "5 s"),
            default_of(DefaultedOption::OutputLimit, "1 GiB"),
        ]
    );
    // `HighQueueTask` sets its queue, cancel grace, output limit, `Retry::none()`, and `Retention::days(7)` explicitly, so none of
    // them are listed as defaults.
    assert_eq!(used_of(&passed, "task high_queue_task"), vec![]);
    assert_eq!(
        used_of(&passed, "task db_step_task"),
        vec![default_of(
            DefaultedOption::Retry,
            "none (at most one attempt)"
        )]
    );
    assert_eq!(
        used_of(&passed, "workflow all_defaults_durable version 1"),
        vec![
            default_of(DefaultedOption::Queue, "default (priority 50)"),
            default_of(DefaultedOption::Retention, "7 days"),
        ]
    );
}

#[test]
fn check_prints_the_defaults_one_line_each() {
    let defs = Definitions::new().task::<AllDefaultsTask>();
    let passed = perennial::check(&defs).expect("the definitions pass the check");
    let printed = passed.to_string();
    for line in [
        "[DEFAULT] queue (task all_defaults_task): default (priority 50)",
        "[DEFAULT] retry (task all_defaults_task): none (at most one attempt)",
        "[DEFAULT] retention (task all_defaults_task): 7 days",
        "[DEFAULT] cancel_grace (task all_defaults_task): 5 s",
        "[DEFAULT] output_limit (task all_defaults_task): 1 GiB",
    ] {
        assert!(printed.contains(line), "{line} is not in:\n{printed}");
    }
}

#[test]
fn a_default_retention_of_the_definitions_is_the_retention_that_check_lists() {
    let defs = Definitions::new()
        .task::<AllDefaultsTask>()
        .default_retention(Retention::days(30));
    let passed = perennial::check(&defs).expect("the definitions pass the check");
    assert!(
        used_of(&passed, "task all_defaults_task")
            .contains(&default_of(DefaultedOption::Retention, "30 days"))
    );
}

struct IsolatedDefaultGraceTask;
#[perennial::task]
impl Task for IsolatedDefaultGraceTask {
    const NAME: &'static str = "isolated_default_grace_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct IsolatedLeaveToBodyTask;
#[perennial::task]
impl Task for IsolatedLeaveToBodyTask {
    const NAME: &'static str = "isolated_leave_to_body_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .on_stop_request(OnStopRequest::LeaveToBody)
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

struct SharedLeaveToBodyTask;
#[perennial::task]
impl Task for SharedLeaveToBodyTask {
    const NAME: &'static str = "shared_leave_to_body_task";
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .on_stop_request(OnStopRequest::LeaveToBody)
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

#[test]
fn a_shared_task_that_names_a_stop_request_choice_is_refused() {
    let err = perennial::check(&Definitions::new().task::<SharedLeaveToBodyTask>())
        .expect_err("only an isolated task has the choice");
    assert!(
        has_code(&err, CheckProblemCode::OnStopRequestOnSharedTask),
        "{err:?}"
    );
}

#[test]
fn isolated_takes_default_cancel_grace_only_when_not_leave_to_body() {
    let defs = Definitions::new()
        .task::<IsolatedDefaultGraceTask>()
        .task::<IsolatedLeaveToBodyTask>();
    let passed = perennial::check(&defs).expect("the definitions pass the check");
    assert!(
        used_of(&passed, "task isolated_default_grace_task")
            .contains(&default_of(DefaultedOption::CancelGrace, "5 s"))
    );
    assert!(
        !used_of(&passed, "task isolated_leave_to_body_task")
            .iter()
            .any(|(option, _)| *option == DefaultedOption::CancelGrace)
    );
}

#[test]
fn a_worker_of_definitions_with_no_queue_is_refused_at_create() {
    let err = Client::create(Definitions::new(), full_worker_config())
        .expect_err("a worker that serves no queue is refused");
    assert!(
        has_code(&err, CheckProblemCode::WorkerServesNoQueue),
        "{err:?}"
    );
}

#[test]
fn a_schedule_set_name_outside_its_bound_is_one_name_invalid() {
    for size in [0, 256] {
        let (at_check, at_create) = refused_at_check_and_create(|| {
            Definitions::new()
                .task::<HighQueueTask>()
                .schedules(ScheduleSet::new("s".repeat(size)))
        });
        for problems in [at_check, at_create] {
            let codes: Vec<CheckProblemCode> = problems.iter().map(|(code, _, _)| *code).collect();
            assert_eq!(codes, [CheckProblemCode::NameInvalid], "{problems:?}");
        }
    }
}
