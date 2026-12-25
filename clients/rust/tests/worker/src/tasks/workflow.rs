//! Workflow node tasks, graphs, and durable functions for Layers 4, 5, and 6 (v0.9.0).

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{
    AllOf, AnyOf, Attempt, AttemptStop, DurableFunction, DurableFunctionSpec, EndHook, EndRequest,
    Execution, FirstOf2, Graph, GraphBuilder, GraphEnd, GraphSpec, HorsiesError, NoError,
    NodeOutcome, NodeOutcomeValue, PublishedValue, QuorumOf, Retention, RunDeadline,
    RunEndHookInput, RunStop, Signal, StepError, Task, TaskSpec, WorkflowContext, outcomes_of,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;

pub const WF_STAGE: PublishedValue<String> = PublishedValue::new("stage");
pub const WF_APPROVAL: Signal<ApprovalMsg, ApprovalReply> = Signal::new("approval", 8);

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum WfCode {
    #[horsies(code = "DELIBERATE_FAIL")]
    DeliberateFail { detail: String },
    #[horsies(code = "UPSTREAM_NOT_OK")]
    UpstreamNotOk { detail: String },
    #[horsies(code = "REJECTED")]
    Rejected { reason: String },
    #[horsies(code = "TRANSIENT")]
    Transient { detail: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalMsg {
    pub approved: bool,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalReply {
    pub accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepInput {
    pub step: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowStepInput {
    pub step: String,
    pub sleep_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntInput {
    pub value: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoubleNodeInput {
    pub upstream: NodeOutcomeValue<i64, WfCode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SumTwoInput {
    pub a: NodeOutcomeValue<i64, WfCode>,
    pub b: NodeOutcomeValue<i64, WfCode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FanInSummaryInput {
    pub outcomes: Vec<NodeOutcomeValue<i64, WfCode>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FanInSummary {
    pub succeeded: Vec<i64>,
    pub failed: usize,
    pub sum: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DictPayload {
    pub entries: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReceiveDictInput {
    pub upstream: NodeOutcomeValue<DictPayload, NoError>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaybeFailInput {
    pub value: i64,
    pub should_fail: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarkInput {
    pub token: String,
    pub label: String,
}

pub struct StepTask;
#[horsies::task]
impl Task for StepTask {
    const NAME: &'static str = "e2e_wf_step";
    type Input = StepInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: StepInput) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("completed_{}", input.step))
    }
}

pub struct SlowStepTask;
#[horsies::task]
impl Task for SlowStepTask {
    const NAME: &'static str = "e2e_wf_slow_step";
    type Input = SlowStepInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: SlowStepInput) -> Result<String, AttemptStop<NoError>> {
        tokio::time::sleep(Duration::from_millis(input.sleep_ms)).await;
        Ok(format!("completed_{}", input.step))
    }
}

pub struct ProduceIntTask;
#[horsies::task]
impl Task for ProduceIntTask {
    const NAME: &'static str = "e2e_wf_produce_int";
    type Input = MaybeFailInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: MaybeFailInput) -> Result<i64, AttemptStop<WfCode>> {
        if input.should_fail {
            return Err(WfCode::DeliberateFail {
                detail: format!("failed_{}", input.value),
            }
            .into());
        }
        Ok(input.value)
    }
}

pub struct DoubleNodeTask;
#[horsies::task]
impl Task for DoubleNodeTask {
    const NAME: &'static str = "e2e_wf_double";
    type Input = DoubleNodeInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: DoubleNodeInput) -> Result<i64, AttemptStop<WfCode>> {
        let outcome = input.upstream.into_inner();
        match &outcome {
            NodeOutcome::Completed(v) => Ok(v * 2),
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => Err(WfCode::UpstreamNotOk {
                detail: format!("{outcome:?}"),
            }
            .into()),
        }
    }
}

pub struct SumTwoTask;
#[horsies::task]
impl Task for SumTwoTask {
    const NAME: &'static str = "e2e_wf_sum_two";
    type Input = SumTwoInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: SumTwoInput) -> Result<i64, AttemptStop<WfCode>> {
        let a_outcome = input.a.into_inner();
        let a = match &a_outcome {
            NodeOutcome::Completed(v) => *v,
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => {
                return Err(WfCode::UpstreamNotOk {
                    detail: format!("a={a_outcome:?}"),
                }
                .into());
            }
        };
        let b_outcome = input.b.into_inner();
        let b = match &b_outcome {
            NodeOutcome::Completed(v) => *v,
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => {
                return Err(WfCode::UpstreamNotOk {
                    detail: format!("b={b_outcome:?}"),
                }
                .into());
            }
        };
        Ok(a + b)
    }
}

pub struct FanInSummaryTask;
#[horsies::task]
impl Task for FanInSummaryTask {
    const NAME: &'static str = "e2e_wf_fan_in_summary";
    type Input = FanInSummaryInput;
    type Output = FanInSummary;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(
        _attempt: Attempt,
        input: FanInSummaryInput,
    ) -> Result<FanInSummary, AttemptStop<NoError>> {
        let mut succeeded = Vec::new();
        let mut failed = 0usize;
        for outcome in input.outcomes {
            match outcome.into_inner() {
                NodeOutcome::Completed(v) => succeeded.push(v),
                NodeOutcome::Failed(_)
                | NodeOutcome::NotCompleted(_)
                | NodeOutcome::NodeNotEnded(_) => failed += 1,
            }
        }
        let sum = succeeded.iter().sum();
        Ok(FanInSummary {
            succeeded,
            failed,
            sum,
        })
    }
}

pub struct ProduceDictTask;
#[horsies::task]
impl Task for ProduceDictTask {
    const NAME: &'static str = "e2e_wf_produce_dict";
    type Input = ();
    type Output = DictPayload;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<DictPayload, AttemptStop<NoError>> {
        Ok(DictPayload {
            entries: BTreeMap::from([("alpha".to_owned(), 10), ("beta".to_owned(), 25)]),
        })
    }
}

pub struct ReceiveDictTask;
#[horsies::task]
impl Task for ReceiveDictTask {
    const NAME: &'static str = "e2e_wf_receive_dict";
    type Input = ReceiveDictInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ReceiveDictInput) -> Result<i64, AttemptStop<NoError>> {
        match input.upstream.into_inner() {
            NodeOutcome::Completed(dict) => Ok(dict.entries.values().sum()),
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => Ok(-1),
        }
    }
}

pub struct MarkTask;
#[horsies::task]
impl Task for MarkTask {
    const NAME: &'static str = "e2e_wf_mark";
    type Input = MarkInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: MarkInput) -> Result<String, AttemptStop<NoError>> {
        let _ = markers::append_line(&input.token, &input.label);
        Ok(input.label)
    }
}

pub struct RecordHookTask;
#[horsies::task]
impl Task for RecordHookTask {
    const NAME: &'static str = "e2e_wf_record_hook";
    type Input = RunEndHookInput<DurableApprovalInput, String, WfCode>;
    type Output = ();
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(
        _attempt: Attempt,
        input: RunEndHookInput<DurableApprovalInput, String, WfCode>,
    ) -> Result<(), AttemptStop<NoError>> {
        let _ = markers::append_line(&format!("hook-{}", input.input.token), "hook_ran");
        Ok(())
    }
}

// ---- Graphs ----

/// Linear + diamond graph: produce(base) -> left(double), right(double) -> sum.
pub struct DiamondGraph;
#[horsies::workflow]
impl Graph for DiamondGraph {
    const NAME: &'static str = "e2e_diamond_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::NoDeadline,
            MaybeFailInput {
                value: 5,
                should_fail: false,
            },
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let root = g.task("root", ProduceIntTask::node_call(input));
        let left = g.task_after(
            "left",
            DoubleNodeTask::node_call(DoubleNodeInput {
                upstream: root.outcome(),
            }),
            AllOf::new().completed(&root),
        );
        let right = g.task_after(
            "right",
            DoubleNodeTask::node_call(DoubleNodeInput {
                upstream: root.outcome(),
            }),
            AllOf::new().completed(&root),
        );
        let sum = g.task_after(
            "sum",
            SumTwoTask::node_call(SumTwoInput {
                a: left.outcome(),
                b: right.outcome(),
            }),
            AllOf::new().completed(&left).completed(&right),
        );
        g.end(&sum, AllOf::new().completed(&sum))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FanOutInput {
    pub items: Vec<MaybeFailInput>,
    pub quorum: usize,
}

/// Fan-out with QuorumOf + FanInSummary reading all ended outcomes.
pub struct FanOutQuorumGraph;
#[horsies::workflow]
impl Graph for FanOutQuorumGraph {
    const NAME: &'static str = "e2e_fanout_quorum_graph";
    const VERSION: u16 = 1;
    type Input = FanOutInput;
    type Output = FanInSummary;
    fn spec() -> GraphSpec<Self> {
        let check_in = FanOutInput {
            items: vec![
                MaybeFailInput {
                    value: 1,
                    should_fail: false,
                },
                MaybeFailInput {
                    value: 2,
                    should_fail: false,
                },
            ],
            quorum: 1,
        };
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, check_in)
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: FanOutInput) -> GraphEnd<FanInSummary> {
        let nodes: Vec<_> = input
            .items
            .into_iter()
            .enumerate()
            .map(|(i, item)| g.task(format!("item_{i}"), ProduceIntTask::node_call(item)))
            .collect();
        let quorum = g.join("quorum", QuorumOf::new(input.quorum).all_completed(&nodes));
        let summary = g.task_after(
            "summary",
            FanInSummaryTask::node_call(FanInSummaryInput {
                outcomes: outcomes_of(&nodes),
            }),
            AllOf::new().completed(&quorum).all_ended(&nodes),
        );
        g.end(&summary, AllOf::new().completed(&summary))
    }
}

/// Dict dataflow graph: ProduceDict -> ReceiveDict.
pub struct DictDataflowGraph;
#[horsies::workflow]
impl Graph for DictDataflowGraph {
    const NAME: &'static str = "e2e_dict_dataflow_graph";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, ())
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<i64> {
        let p = g.task("produce", ProduceDictTask::node_call(()));
        let r = g.task_after(
            "receive",
            ReceiveDictTask::node_call(ReceiveDictInput {
                upstream: p.outcome(),
            }),
            AllOf::new().completed(&p),
        );
        g.end(&r, AllOf::new().completed(&r))
    }
}

/// AnyOf join graph: two branches, proceeds when either succeeds.
pub struct AnyOfGraph;
#[horsies::workflow]
impl Graph for AnyOfGraph {
    const NAME: &'static str = "e2e_anyof_graph";
    const VERSION: u16 = 1;
    type Input = (MaybeFailInput, MaybeFailInput);
    type Output = FanInSummary;
    fn spec() -> GraphSpec<Self> {
        let check_in = (
            MaybeFailInput {
                value: 1,
                should_fail: false,
            },
            MaybeFailInput {
                value: 2,
                should_fail: false,
            },
        );
        GraphSpec::new(Execution::Isolated, RunDeadline::NoDeadline, check_in)
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn build(
        g: &mut GraphBuilder,
        input: (MaybeFailInput, MaybeFailInput),
    ) -> GraphEnd<FanInSummary> {
        let a = g.task("a", ProduceIntTask::node_call(input.0));
        let b = g.task("b", ProduceIntTask::node_call(input.1));
        let any = g.join("any_ok", AnyOf::new().completed(&a).completed(&b));
        let sum = g.task_after(
            "summary",
            FanInSummaryTask::node_call(FanInSummaryInput {
                outcomes: vec![a.outcome(), b.outcome()],
            }),
            AllOf::new().completed(&any).ended(&a).ended(&b),
        );
        g.end(&sum, AllOf::new().completed(&sum))
    }
}

// ---- Durable Functions ----

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DurableApprovalInput {
    pub token: String,
    pub value: i64,
}

/// Durable function: runs a step, publishes stage, waits for approval signal
/// with reply, then completes or fails, with an end hook.
pub struct DurableApprovalWf;
#[horsies::workflow]
impl DurableFunction for DurableApprovalWf {
    const NAME: &'static str = "e2e_durable_approval";
    const VERSION: u16 = 1;
    type Input = DurableApprovalInput;
    type Output = String;
    type Error = WfCode;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
            .signal(WF_APPROVAL)
            .publish(WF_STAGE)
            .end_hook(EndHook::task(
                RecordHookTask::definition(),
                Some(Duration::from_secs(30)),
            ))
    }
    async fn run(
        ctx: WorkflowContext,
        input: DurableApprovalInput,
    ) -> Result<String, RunStop<WfCode>> {
        ctx.publish(WF_STAGE, "step_started".to_owned()).await;
        let step_val = match ctx
            .run_step(ProduceIntTask::step_call(MaybeFailInput {
                value: input.value,
                should_fail: false,
            }))
            .await
        {
            Ok(value) => value,
            Err(StepError::Failed(error)) => return Err(error.into()),
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        };
        ctx.publish(WF_STAGE, "awaiting_approval".to_owned()).await;
        match ctx
            .wait_first(
                (WF_APPROVAL.arrival(), EndRequest::arrival()),
                Duration::from_secs(60),
            )
            .await
        {
            FirstOf2::First(arrival) => {
                if arrival.payload.approved {
                    ctx.reply(&arrival, ApprovalReply { accepted: true }).await;
                    Ok(format!("approved:{step_val}:{}", arrival.payload.note))
                } else {
                    ctx.reply(&arrival, ApprovalReply { accepted: false }).await;
                    Err(WfCode::Rejected {
                        reason: arrival.payload.note,
                    }
                    .into())
                }
            }
            FirstOf2::Second(request) => Err(request.end_run_cancelled()),
            FirstOf2::TimeReached(_) => Err(WfCode::Rejected {
                reason: "approval timed out".to_owned(),
            }
            .into()),
        }
    }
}

/// Linear graph: a -> b -> c, each node doubles the value of the node before it.
pub struct LinearGraph;
#[horsies::workflow]
impl Graph for LinearGraph {
    const NAME: &'static str = "e2e_linear_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::NoDeadline,
            MaybeFailInput {
                value: 5,
                should_fail: false,
            },
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let a = g.task("a", ProduceIntTask::node_call(input));
        let b = g.task_after(
            "b",
            DoubleNodeTask::node_call(DoubleNodeInput {
                upstream: a.outcome(),
            }),
            AllOf::new().completed(&a),
        );
        let c = g.task_after(
            "c",
            DoubleNodeTask::node_call(DoubleNodeInput {
                upstream: b.outcome(),
            }),
            AllOf::new().completed(&b),
        );
        g.end(&c, AllOf::new().completed(&c))
    }
}

/// Fan-out whose aggregator waits for every branch to complete: one failed branch skips it.
pub struct FanOutAllGraph;
#[horsies::workflow]
impl Graph for FanOutAllGraph {
    const NAME: &'static str = "e2e_fanout_all_graph";
    const VERSION: u16 = 1;
    type Input = FanOutInput;
    type Output = FanInSummary;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::NoDeadline,
            FanOutInput {
                items: vec![MaybeFailInput {
                    value: 1,
                    should_fail: false,
                }],
                quorum: 1,
            },
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: FanOutInput) -> GraphEnd<FanInSummary> {
        let nodes: Vec<_> = input
            .items
            .into_iter()
            .enumerate()
            .map(|(i, item)| g.task(format!("item_{i}"), ProduceIntTask::node_call(item)))
            .collect();
        let aggregate = g.task_after(
            "aggregate",
            FanInSummaryTask::node_call(FanInSummaryInput {
                outcomes: outcomes_of(&nodes),
            }),
            AllOf::new().all_completed(&nodes),
        );
        g.end(&aggregate, AllOf::new().completed(&aggregate))
    }
}
