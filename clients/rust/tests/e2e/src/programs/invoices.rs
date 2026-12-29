//! Scenario GRF-01: invoice graphs. Three graphs of tasks built from their input, every node outcome read back.

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphSpec, NodeOutcome, NodeOutcomeValue, NodeValue, PerennialError, Reason, Retry, Task,
    TaskSpec, Worker, outcomes_of, sets::NodeEndReason, values_of,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, GateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, RETRY_DELAY, WORKFLOW_DEADLINE, apply, mixed_worker,
    start_only,
};
use crate::selection::Mode;

pub const INVOICE_GATE: &str = "invoice";
pub const RATE_ATTEMPTS: u32 = 3;
pub const RATE_BUSY: &str = "RATE_BUSY";
pub const ISOLATED_PROCESSES: u32 = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvoiceIn {
    pub invoice_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScalarIn {
    pub invoice_id: String,
    pub label: String,
    pub base: i64,
    pub parent: Option<NodeValue<i64>>,
    pub literal_parent: i64,
    pub gated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairIn {
    pub invoice_id: String,
    pub label: String,
    pub base: i64,
    pub left: NodeValue<i64>,
    pub right: NodeValue<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManyIn {
    pub invoice_id: String,
    pub label: String,
    pub base: i64,
    pub upstream: Vec<NodeValue<i64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewIn {
    pub invoice_id: String,
    pub merge_value: NodeValue<i64>,
    pub merge_outcome: NodeOutcomeValue<i64, RateBusy>,
    pub failed: Vec<NodeOutcomeValue<i64, RateBusy>>,
    pub tax_chain: NodeOutcomeValue<i64, RateBusy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewReport {
    pub invoice_id: String,
    pub merge_value: i64,
    pub merge_completed: bool,
    pub failed: Vec<String>,
    pub tax_chain: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum RateBusy {
    #[perennial(code = "RATE_BUSY")]
    RateBusy { invoice_id: String },
}

pub fn key_of(invoice_id: &str, label: &str) -> String {
    format!("{invoice_id}:{label}")
}

pub fn end_label<T>(outcome: NodeOutcome<T, RateBusy, NodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "COMPLETED".to_owned(),
        NodeOutcome::Failed(RateBusy::RateBusy { .. }) => RATE_BUSY.to_owned(),
        NodeOutcome::NotCompleted(not_completed) => not_completed.reason.code().text().to_owned(),
        NodeOutcome::NodeNotEnded(_) => "UNEXPECTED NodeNotEnded".to_owned(),
    }
}

fn rate_retry() -> Retry<RateBusy> {
    Retry::fixed(RATE_ATTEMPTS, RETRY_DELAY).on(RateBusy::RATE_BUSY)
}

fn scalar(
    invoice: &InvoiceIn,
    label: &str,
    base: i64,
    parent: Option<NodeValue<i64>>,
    literal_parent: i64,
    gated: bool,
) -> ScalarIn {
    ScalarIn {
        invoice_id: invoice.invoice_id.clone(),
        label: label.to_owned(),
        base,
        parent,
        literal_parent,
        gated,
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct ChainStep;

            #[perennial::task]
            impl Task for ChainStep {
                const NAME: &'static str = "grf01_chain_step";
                type Input = ScalarIn;
                type Output = i64;
                type Error = RateBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ScalarIn,
                ) -> Result<i64, AttemptStop<RateBusy>> {
                    let key = key_of(&value.invoice_id, &value.label);
                    start_only("node", &key, &attempt).await;
                    if value.gated {
                        match ledger::wait_gate(INVOICE_GATE).await {
                            Ok(GateAnswer::Open) => {}
                            Ok(GateAnswer::TimedOut(closed)) => {
                                panic!("node {key}: the gate {} was never opened", closed.gate)
                            }
                            Err(error) => panic!("node {key}: the gate: {error}"),
                        }
                    }
                    apply("node", &key, &attempt).await;
                    let parent = match value.parent {
                        Some(parent) => parent.into_inner(),
                        None => value.literal_parent,
                    };
                    Ok(value.base + parent)
                }
            }

            pub struct PairStep;

            #[perennial::task]
            impl Task for PairStep {
                const NAME: &'static str = "grf01_pair_step";
                type Input = PairIn;
                type Output = i64;
                type Error = RateBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: PairIn,
                ) -> Result<i64, AttemptStop<RateBusy>> {
                    let key = key_of(&value.invoice_id, &value.label);
                    start_only("node", &key, &attempt).await;
                    apply("node", &key, &attempt).await;
                    Ok(value.base + value.left.into_inner() + value.right.into_inner())
                }
            }

            pub struct ManyStep;

            #[perennial::task]
            impl Task for ManyStep {
                const NAME: &'static str = "grf01_many_step";
                type Input = ManyIn;
                type Output = i64;
                type Error = RateBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ManyIn,
                ) -> Result<i64, AttemptStop<RateBusy>> {
                    let key = key_of(&value.invoice_id, &value.label);
                    start_only("node", &key, &attempt).await;
                    apply("node", &key, &attempt).await;
                    let sum: i64 = value
                        .upstream
                        .into_iter()
                        .map(|value| value.into_inner())
                        .sum();
                    Ok(value.base + sum)
                }
            }

            pub struct TaxRaiser;

            #[perennial::task]
            impl Task for TaxRaiser {
                const NAME: &'static str = "grf01_tax_raiser";
                type Input = ScalarIn;
                type Output = i64;
                type Error = RateBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ScalarIn,
                ) -> Result<i64, AttemptStop<RateBusy>> {
                    let key = key_of(&value.invoice_id, &value.label);
                    start_only("node", &key, &attempt).await;
                    panic!("tax service refused {}", value.invoice_id);
                }
            }

            pub struct RateLookup;

            #[perennial::task]
            impl Task for RateLookup {
                const NAME: &'static str = "grf01_rate_lookup";
                type Input = ScalarIn;
                type Output = i64;
                type Error = RateBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(rate_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: ScalarIn,
                ) -> Result<i64, AttemptStop<RateBusy>> {
                    let key = key_of(&value.invoice_id, &value.label);
                    start_only("node", &key, &attempt).await;
                    Err(RateBusy::RateBusy {
                        invoice_id: value.invoice_id,
                    }
                    .into())
                }
            }

            pub struct ReviewTask;

            #[perennial::task]
            impl Task for ReviewTask {
                const NAME: &'static str = "grf01_review";
                type Input = ReviewIn;
                type Output = ReviewReport;
                type Error = RateBusy;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: ReviewIn,
                ) -> Result<ReviewReport, AttemptStop<RateBusy>> {
                    let key = key_of(&value.invoice_id, "review");
                    start_only("node", &key, &attempt).await;
                    apply("node", &key, &attempt).await;
                    let merge_completed =
                        matches!(value.merge_outcome.into_inner(), NodeOutcome::Completed(_));
                    Ok(ReviewReport {
                        invoice_id: value.invoice_id,
                        merge_value: value.merge_value.into_inner(),
                        merge_completed,
                        failed: value
                            .failed
                            .into_iter()
                            .map(|o| end_label(o.into_inner()))
                            .collect(),
                        tax_chain: end_label(value.tax_chain.into_inner()),
                    })
                }
            }

            pub struct InvoiceDag;

            #[perennial::workflow]
            impl Graph for InvoiceDag {
                const NAME: &'static str = "grf01_invoice_dag";
                const VERSION: u16 = 1;
                type Input = InvoiceIn;
                type Output = ReviewReport;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        InvoiceIn {
                            invoice_id: "check".to_owned(),
                        },
                    )
                    // The builder object goes to the closure that makes the four line nodes.
                    .other_target(ChainStep::definition())
                }

                fn build(g: &mut GraphBuilder, value: InvoiceIn) -> GraphEnd<ReviewReport> {
                    let inv = value.invoice_id.as_str();
                    let fetch = g.task(
                        "fetch",
                        ChainStep::node_call(scalar(&value, "fetch", 1, None, 0, true)),
                    );
                    let validate = g.task_after(
                        "validate",
                        ChainStep::node_call(scalar(
                            &value,
                            "validate",
                            10,
                            Some(fetch.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&fetch),
                    );
                    let enrich = g.task_after(
                        "enrich",
                        ChainStep::node_call(scalar(
                            &value,
                            "enrich",
                            100,
                            Some(validate.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&validate),
                    );
                    let line = |g: &mut GraphBuilder, name: &str, base: i64| {
                        g.task_after(
                            format!("line_{name}"),
                            ChainStep::node_call(scalar(
                                &value,
                                &format!("line_{name}"),
                                base,
                                Some(enrich.value()),
                                0,
                                false,
                            )),
                            AllOf::new().completed(&enrich),
                        )
                    };
                    let line_a = line(g, "a", 1000);
                    let line_b = line(g, "b", 2000);
                    let line_c = line(g, "c", 3000);
                    let line_d = line(g, "d", 4000);
                    let left = g.task_after(
                        "left",
                        ChainStep::node_call(scalar(
                            &value,
                            "left",
                            5,
                            Some(line_a.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&line_a),
                    );
                    let right = g.task_after(
                        "right",
                        ChainStep::node_call(scalar(
                            &value,
                            "right",
                            6,
                            Some(line_a.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&line_a),
                    );
                    let merge = g.task_after(
                        "merge",
                        PairStep::node_call(PairIn {
                            invoice_id: inv.to_owned(),
                            label: "merge".to_owned(),
                            base: 7,
                            left: left.value(),
                            right: right.value(),
                        }),
                        AllOf::new().completed(&left).completed(&right),
                    );
                    let l1_x = g.task_after(
                        "l1_x",
                        ChainStep::node_call(scalar(
                            &value,
                            "l1_x",
                            20,
                            Some(line_b.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&line_b),
                    );
                    let l1_y = g.task_after(
                        "l1_y",
                        ChainStep::node_call(scalar(
                            &value,
                            "l1_y",
                            30,
                            Some(line_c.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&line_c),
                    );
                    let upstream_nodes = vec![l1_x, l1_y];
                    let l2 = g.task_after(
                        "l2",
                        ManyStep::node_call(ManyIn {
                            invoice_id: inv.to_owned(),
                            label: "l2".to_owned(),
                            base: 40,
                            upstream: values_of(&upstream_nodes),
                        }),
                        AllOf::new().all_completed(&upstream_nodes),
                    );
                    let l3 = g.task_after(
                        "l3",
                        PairStep::node_call(PairIn {
                            invoice_id: inv.to_owned(),
                            label: "l3".to_owned(),
                            base: 50,
                            left: l2.value(),
                            right: merge.value(),
                        }),
                        AllOf::new().completed(&l2).completed(&merge),
                    );
                    let bad_tax = g.task_after(
                        "bad_tax",
                        TaxRaiser::node_call(scalar(
                            &value,
                            "bad_tax",
                            0,
                            Some(line_d.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&line_d),
                    );
                    let post_tax = g.task_after(
                        "post_tax",
                        ChainStep::node_call(scalar(
                            &value,
                            "post_tax",
                            0,
                            Some(bad_tax.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&bad_tax),
                    );
                    let ledger_tax = g.task_after(
                        "ledger_tax",
                        ChainStep::node_call(scalar(
                            &value,
                            "ledger_tax",
                            0,
                            Some(post_tax.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&post_tax),
                    );
                    let rate = g.task_after(
                        "rate_lookup",
                        RateLookup::node_call(scalar(
                            &value,
                            "rate_lookup",
                            0,
                            Some(enrich.value()),
                            0,
                            false,
                        )),
                        AllOf::new().completed(&enrich),
                    );
                    let failed_nodes = vec![bad_tax, rate];
                    let review = g.task_after(
                        "review",
                        ReviewTask::node_call(ReviewIn {
                            invoice_id: inv.to_owned(),
                            merge_value: merge.value(),
                            merge_outcome: merge.outcome(),
                            failed: outcomes_of(&failed_nodes),
                            tax_chain: ledger_tax.outcome(),
                        }),
                        AllOf::new()
                            .completed(&merge)
                            .all_ended(&failed_nodes)
                            .ended(&ledger_tax),
                    );
                    g.end(&review, AllOf::new().completed(&l3).completed(&review))
                }
            }

            pub struct SoloGraph;

            #[perennial::workflow]
            impl Graph for SoloGraph {
                const NAME: &'static str = "grf01_solo_graph";
                const VERSION: u16 = 1;
                type Input = InvoiceIn;
                type Output = i64;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        InvoiceIn {
                            invoice_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: InvoiceIn) -> GraphEnd<i64> {
                    let solo = g.task(
                        "solo",
                        ChainStep::node_call(scalar(&value, "solo", 7, None, 35, false)),
                    );
                    g.end(&solo, AllOf::new().completed(&solo))
                }
            }

            pub struct FailingChain;

            #[perennial::workflow]
            impl Graph for FailingChain {
                const NAME: &'static str = "grf01_failing_chain";
                const VERSION: u16 = 1;
                type Input = InvoiceIn;
                type Output = i64;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        InvoiceIn {
                            invoice_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: InvoiceIn) -> GraphEnd<i64> {
                    let c1 = g.task(
                        "c1",
                        ChainStep::node_call(scalar(&value, "c1", 1, None, 0, false)),
                    );
                    let c2 = g.task_after(
                        "c2",
                        TaxRaiser::node_call(scalar(&value, "c2", 0, Some(c1.value()), 0, false)),
                        AllOf::new().completed(&c1),
                    );
                    let c3 = g.task_after(
                        "c3",
                        ChainStep::node_call(scalar(&value, "c3", 0, Some(c2.value()), 0, false)),
                        AllOf::new().completed(&c2),
                    );
                    let c4 = g.task_after(
                        "c4",
                        ChainStep::node_call(scalar(&value, "c4", 0, Some(c3.value()), 0, false)),
                        AllOf::new().completed(&c3),
                    );
                    g.end(&c4, AllOf::new().completed(&c4))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<ChainStep>()
                    .task::<PairStep>()
                    .task::<ManyStep>()
                    .task::<TaxRaiser>()
                    .task::<RateLookup>()
                    .task::<ReviewTask>()
                    .graph::<InvoiceDag>()
                    .graph::<SoloGraph>()
                    .graph::<FailingChain>()
            }

            pub fn invoice_dag_call(input: InvoiceIn) -> GraphCall<InvoiceIn, ReviewReport> {
                InvoiceDag::call(input)
            }

            pub fn solo_call(input: InvoiceIn) -> GraphCall<InvoiceIn, i64> {
                SoloGraph::call(input)
            }

            pub fn failing_chain_call(input: InvoiceIn) -> GraphCall<InvoiceIn, i64> {
                FailingChain::call(input)
            }

            pub fn chain_definition()
            -> perennial::DefinitionRef<perennial::TaskRunRef<ScalarIn, i64, RateBusy>> {
                ChainStep::definition()
            }

            pub fn pair_definition()
            -> perennial::DefinitionRef<perennial::TaskRunRef<PairIn, i64, RateBusy>> {
                PairStep::definition()
            }

            pub fn many_definition()
            -> perennial::DefinitionRef<perennial::TaskRunRef<ManyIn, i64, RateBusy>> {
                ManyStep::definition()
            }

            pub fn tax_definition()
            -> perennial::DefinitionRef<perennial::TaskRunRef<ScalarIn, i64, RateBusy>> {
                TaxRaiser::definition()
            }

            pub fn rate_definition()
            -> perennial::DefinitionRef<perennial::TaskRunRef<ScalarIn, i64, RateBusy>> {
                RateLookup::definition()
            }

            pub fn review_definition()
            -> perennial::DefinitionRef<perennial::TaskRunRef<ReviewIn, ReviewReport, RateBusy>>
            {
                ReviewTask::definition()
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => {
            mixed_worker(&format!("grf01-{}", mode.name()), ISOLATED_PROCESSES)
        }
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub fn invoice_dag_call(mode: Mode, input: InvoiceIn) -> GraphCall<InvoiceIn, ReviewReport> {
    match mode {
        Mode::Isolated => isolated::invoice_dag_call(input),
        Mode::SharedAsync => shared_async::invoice_dag_call(input),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub fn solo_call(mode: Mode, input: InvoiceIn) -> GraphCall<InvoiceIn, i64> {
    match mode {
        Mode::Isolated => isolated::solo_call(input),
        Mode::SharedAsync => shared_async::solo_call(input),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub fn failing_chain_call(mode: Mode, input: InvoiceIn) -> GraphCall<InvoiceIn, i64> {
    match mode {
        Mode::Isolated => isolated::failing_chain_call(input),
        Mode::SharedAsync => shared_async::failing_chain_call(input),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub type InvoiceDagRef = perennial::GraphRunRef<InvoiceIn, ReviewReport>;
pub type SoloRef = perennial::GraphRunRef<InvoiceIn, i64>;
pub type FailingChainRef = perennial::GraphRunRef<InvoiceIn, i64>;

pub fn invoice_dag_ref(id: perennial::WorkflowRunId) -> InvoiceDagRef {
    isolated::InvoiceDag::ref_of(id)
}

pub fn chain_definition() -> perennial::DefinitionRef<perennial::TaskRunRef<ScalarIn, i64, RateBusy>>
{
    isolated::chain_definition()
}

pub fn pair_definition() -> perennial::DefinitionRef<perennial::TaskRunRef<PairIn, i64, RateBusy>> {
    isolated::pair_definition()
}

pub fn many_definition() -> perennial::DefinitionRef<perennial::TaskRunRef<ManyIn, i64, RateBusy>> {
    isolated::many_definition()
}

pub fn tax_definition() -> perennial::DefinitionRef<perennial::TaskRunRef<ScalarIn, i64, RateBusy>>
{
    isolated::tax_definition()
}

pub fn rate_definition() -> perennial::DefinitionRef<perennial::TaskRunRef<ScalarIn, i64, RateBusy>>
{
    isolated::rate_definition()
}

pub fn review_definition()
-> perennial::DefinitionRef<perennial::TaskRunRef<ReviewIn, ReviewReport, RateBusy>> {
    isolated::review_definition()
}

pub fn chain_ref(id: perennial::TaskRunId) -> perennial::TaskRunRef<ScalarIn, i64, RateBusy> {
    isolated::ChainStep::ref_of(id)
}

pub fn pair_ref(id: perennial::TaskRunId) -> perennial::TaskRunRef<PairIn, i64, RateBusy> {
    isolated::PairStep::ref_of(id)
}

pub fn many_ref(id: perennial::TaskRunId) -> perennial::TaskRunRef<ManyIn, i64, RateBusy> {
    isolated::ManyStep::ref_of(id)
}

pub fn tax_ref(id: perennial::TaskRunId) -> perennial::TaskRunRef<ScalarIn, i64, RateBusy> {
    isolated::TaxRaiser::ref_of(id)
}

pub fn rate_ref(id: perennial::TaskRunId) -> perennial::TaskRunRef<ScalarIn, i64, RateBusy> {
    isolated::RateLookup::ref_of(id)
}

pub fn review_ref(
    id: perennial::TaskRunId,
) -> perennial::TaskRunRef<ReviewIn, ReviewReport, RateBusy> {
    isolated::ReviewTask::ref_of(id)
}

pub fn task_ref(
    node: &str,
    id: perennial::TaskRunId,
) -> perennial::TaskRunRef<serde_json::Value, serde_json::Value, serde_json::Value> {
    let name = match node {
        "merge" | "l3" => "grf01_pair_step",
        "l2" => "grf01_many_step",
        "bad_tax" => "grf01_tax_raiser",
        "rate_lookup" => "grf01_rate_lookup",
        "review" => "grf01_review",
        _ => "grf01_chain_step",
    };
    serde_json::from_value(serde_json::json!({"id": id.to_string(), "task_name": name}))
        .expect("a task run ref")
}
