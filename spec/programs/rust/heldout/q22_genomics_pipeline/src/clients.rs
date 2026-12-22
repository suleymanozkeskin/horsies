use crate::domain::{
    AlignedReads, CohortSummaryOutput, FinalizeCohortInput, QualityMetrics, SampleSpec,
    SampleVariantReport,
};

#[derive(Debug, Clone)]
pub enum SequencingClientError {
    ComputeUnavailable(String),
    CorruptFastq(String),
}

pub struct SequencingEngineClient;

impl SequencingEngineClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn align_reads(
        &self,
        sample: &SampleSpec,
        operation_key: &str,
    ) -> Result<AlignedReads, SequencingClientError> {
        let _ = (&sample.fastq_uri, &sample.reference_genome);
        Ok(AlignedReads {
            sample_id: sample.sample_id.clone(),
            bam_uri: format!("s3://genomics-bam/{}/{operation_key}.bam", sample.cohort_id),
            mapped_reads: 1_000_000,
        })
    }

    pub async fn compute_qc(
        &self,
        sample: &SampleSpec,
        operation_key: &str,
    ) -> Result<QualityMetrics, SequencingClientError> {
        let _ = (&sample.fastq_uri, operation_key);
        Ok(QualityMetrics {
            sample_id: sample.sample_id.clone(),
            mean_coverage: 32.5,
            q30_percent: 94.2,
        })
    }

    /// Calls variants and stores the per-sample VCF idempotently using operation_key alone.
    pub async fn call_variants(
        &self,
        cohort_id: &str,
        sample_id: &str,
        aligned: &AlignedReads,
        quality: &QualityMetrics,
        operation_key: &str,
    ) -> Result<SampleVariantReport, SequencingClientError> {
        let _ = (&aligned.bam_uri, quality.mean_coverage);
        Ok(SampleVariantReport {
            cohort_id: cohort_id.to_string(),
            sample_id: sample_id.to_string(),
            vcf_uri: format!("s3://genomics-vcf/{cohort_id}/{operation_key}.vcf.gz"),
            variant_count: 42_000,
        })
    }

    /// Publishes the cohort manifest once 95% of sample runs complete, using operation_key alone.
    pub async fn finalize_cohort(
        &self,
        input: &FinalizeCohortInput,
        operation_key: &str,
    ) -> Result<CohortSummaryOutput, SequencingClientError> {
        Ok(CohortSummaryOutput {
            cohort_id: input.cohort_id.clone(),
            total_samples: input.total_samples,
            quorum_required: input.quorum_required,
            completed_samples: input.quorum_required,
            manifest_uri: format!(
                "s3://genomics-manifests/{}/{operation_key}.json",
                input.cohort_id
            ),
        })
    }
}
