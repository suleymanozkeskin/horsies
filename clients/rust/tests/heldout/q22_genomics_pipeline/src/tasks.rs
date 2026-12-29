use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry,
    Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use crate::clients::{SequencingClientError, SequencingEngineClient};
use crate::domain::{
    AlignedReads, CallVariantsInput, CohortSummaryOutput, FinalizeCohortInput, QualityMetrics,
    SampleSpec, SampleVariantReport,
};

pub const GENOMICS_TASKS_QUEUE: Queue = Queue::new("genomics.compute", 30);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum SequencingError {
    #[perennial(code = "COMPUTE_UNAVAILABLE")]
    ComputeUnavailable { message: String },
    #[perennial(code = "CORRUPT_FASTQ")]
    CorruptFastq { detail: String },
}

fn map_seq_error(err: SequencingClientError) -> SequencingError {
    match err {
        SequencingClientError::ComputeUnavailable(message) => {
            SequencingError::ComputeUnavailable { message }
        }
        SequencingClientError::CorruptFastq(detail) => SequencingError::CorruptFastq { detail },
    }
}

/// Every sequencing call: shared, retried on an unavailable compute engine or a process loss, 30 seconds to reach a
/// cancel point. The engine deduplicates by the operation key, which is the same in every attempt.
fn sequencing_task_spec<D: Task<Error = SequencingError>>(
    max_attempts: u32,
    timeout: Duration,
    retention: Retention,
) -> TaskSpec<D> {
    let retry = Retry::exponential(
        max_attempts,
        Duration::from_secs(10),
        Duration::from_secs(180),
    )
    .jitter_pct(20)
    .on(SequencingError::COMPUTE_UNAVAILABLE)
    .on_built_in(PROCESS_LOSS_CODES);
    TaskSpec::new(Execution::Shared, timeout)
        .queue(GENOMICS_TASKS_QUEUE)
        .retry(retry)
        .retention(retention)
        .cancel_grace(Duration::from_secs(30))
}

pub struct AlignReads;

#[perennial::task]
impl Task for AlignReads {
    const NAME: &'static str = "genomics.align_reads";
    type Input = SampleSpec;
    type Output = AlignedReads;
    type Error = SequencingError;

    fn spec() -> TaskSpec<Self> {
        sequencing_task_spec(4, Duration::from_secs(1800), Retention::days(180))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = SequencingEngineClient::connect();
        let output = client
            .align_reads(&input, attempt.operation_key())
            .await
            .map_err(map_seq_error)?;
        Ok(output)
    }
}

pub struct ComputeQualityControl;

#[perennial::task]
impl Task for ComputeQualityControl {
    const NAME: &'static str = "genomics.compute_qc";
    type Input = SampleSpec;
    type Output = QualityMetrics;
    type Error = SequencingError;

    fn spec() -> TaskSpec<Self> {
        sequencing_task_spec(4, Duration::from_secs(900), Retention::days(180))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = SequencingEngineClient::connect();
        let output = client
            .compute_qc(&input, attempt.operation_key())
            .await
            .map_err(map_seq_error)?;
        Ok(output)
    }
}

pub struct CallVariants;

#[perennial::task]
impl Task for CallVariants {
    const NAME: &'static str = "genomics.call_variants";
    type Input = CallVariantsInput;
    type Output = SampleVariantReport;
    type Error = SequencingError;

    fn spec() -> TaskSpec<Self> {
        sequencing_task_spec(4, Duration::from_secs(1800), Retention::days(180))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let aligned = input.aligned.into_inner();
        let quality = input.quality.into_inner();
        let client = SequencingEngineClient::connect();
        let output = client
            .call_variants(
                &input.cohort_id,
                &input.sample_id,
                &aligned,
                &quality,
                attempt.operation_key(),
            )
            .await
            .map_err(map_seq_error)?;
        Ok(output)
    }
}

pub struct FinalizeCohort;

#[perennial::task]
impl Task for FinalizeCohort {
    const NAME: &'static str = "genomics.finalize_cohort";
    type Input = FinalizeCohortInput;
    type Output = CohortSummaryOutput;
    type Error = SequencingError;

    fn spec() -> TaskSpec<Self> {
        sequencing_task_spec(5, Duration::from_secs(600), Retention::days(365))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = SequencingEngineClient::connect();
        let output = client
            .finalize_cohort(&input, attempt.operation_key())
            .await
            .map_err(map_seq_error)?;
        Ok(output)
    }
}
