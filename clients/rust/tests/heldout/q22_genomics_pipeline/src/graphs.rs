use std::time::Duration;

use horsies::{
    AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, Queue, QuorumOf, Retention,
    RunLimit, Task, WhenFull,
};

use crate::domain::{
    CallVariantsInput, CohortInput, CohortSummaryOutput, FinalizeCohortInput, MIN_COHORT_SAMPLES,
    SampleSpec, SampleVariantReport,
};
use crate::tasks::{AlignReads, CallVariants, ComputeQualityControl, FinalizeCohort};

pub const GENOMICS_WORKFLOW_QUEUE: Queue = Queue::new("genomics.workflows", 25);
pub const SAMPLE_CONCURRENCY_LIMIT_NAME: &str = "genomics.max_open_samples";

/// At most 50 open sample runs per cohort on every path that makes one (a child node, a direct start, a rerun).
/// Extra samples wait their turn in order.
pub const SAMPLE_CONCURRENCY_LIMIT: RunLimit =
    RunLimit::new(SAMPLE_CONCURRENCY_LIMIT_NAME, 50, WhenFull::Wait);

/// The share of sample runs that must complete before the cohort manifest is written.
const QUORUM_PERCENT: usize = 95;

fn sample_cohort_key(input: &SampleSpec) -> String {
    input.cohort_id.clone()
}

fn check_sample_input() -> SampleSpec {
    SampleSpec {
        cohort_id: "check-cohort".to_string(),
        sample_id: "S-0001".to_string(),
        fastq_uri: "s3://check-bucket/S-0001.fastq.gz".to_string(),
        reference_genome: "GRCh38".to_string(),
    }
}

fn check_cohort_input() -> CohortInput {
    let samples = (0..MIN_COHORT_SAMPLES)
        .map(|i| SampleSpec {
            cohort_id: "check-cohort".to_string(),
            sample_id: format!("S-{i:04}"),
            fastq_uri: format!("s3://check-bucket/S-{i:04}.fastq.gz"),
            reference_genome: "GRCh38".to_string(),
        })
        .collect();
    CohortInput {
        cohort_id: "check-cohort".to_string(),
        samples,
    }
}

/// The child graph of one sample: alignment and QC run at the same time, then variant calling.
/// If a code change breaks this builder for some samples, those children quarantine; the parent cohort waits
/// visibly and the other children go on.
pub struct SampleAnalysis;

#[horsies::workflow]
impl Graph for SampleAnalysis {
    const NAME: &'static str = "genomics.sample_analysis";
    const VERSION: u16 = 1;
    type Input = SampleSpec;
    type Output = SampleVariantReport;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            Duration::from_secs(24 * 3600),
            check_sample_input(),
        )
        .queue(GENOMICS_WORKFLOW_QUEUE)
        .retention(Retention::days(180))
        .run_limit(SAMPLE_CONCURRENCY_LIMIT.per_key("cohort_id", sample_cohort_key))
    }

    fn build(g: &mut GraphBuilder, input: SampleSpec) -> GraphEnd<SampleVariantReport> {
        let align = g.task("align_reads", AlignReads::node_call(input.clone()));
        let qc = g.task(
            "compute_qc",
            ComputeQualityControl::node_call(input.clone()),
        );

        let call_variants = CallVariants::node_call(CallVariantsInput {
            cohort_id: input.cohort_id,
            sample_id: input.sample_id,
            aligned: align.value(),
            quality: qc.value(),
        });
        let variants = g.task_after(
            "call_variants",
            call_variants,
            AllOf::new().completed(&align).completed(&qc),
        );
        g.end(&variants, AllOf::new().completed(&variants))
    }
}

/// The root cohort graph, built from 2,000 to 8,000 samples. Node ids are `sample:<sample_id>`, so a repeated start
/// never makes a second child. The manifest is written once 95% of the sample children complete; the run then
/// ends and horsies stops the remaining children.
pub struct GenomicsPipeline;

#[horsies::workflow]
impl Graph for GenomicsPipeline {
    const NAME: &'static str = "genomics.cohort_pipeline";
    const VERSION: u16 = 1;
    type Input = CohortInput;
    type Output = CohortSummaryOutput;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            Duration::from_secs(7 * 86_400),
            check_cohort_input(),
        )
        .queue(GENOMICS_WORKFLOW_QUEUE)
        .retention(Retention::days(365))
    }

    fn build(g: &mut GraphBuilder, input: CohortInput) -> GraphEnd<CohortSummaryOutput> {
        let total = input.samples.len();
        let children: Vec<_> = input
            .samples
            .into_iter()
            .map(|sample| {
                let node_id = format!("sample:{}", sample.sample_id);
                g.child(node_id, SampleAnalysis::child_call(sample))
            })
            .collect();

        let quorum_required = (total * QUORUM_PERCENT).div_ceil(100);
        let quorum = QuorumOf::new(quorum_required).all_completed(&children);

        let finalize_call = FinalizeCohort::node_call(FinalizeCohortInput {
            cohort_id: input.cohort_id,
            total_samples: total as u32,
            quorum_required: quorum_required as u32,
        });
        let finalize = g.task_after("finalize_cohort", finalize_call, quorum);
        g.end(&finalize, AllOf::new().completed(&finalize))
    }
}
