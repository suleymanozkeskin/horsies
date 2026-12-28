use std::collections::HashMap;

use perennial::NodeValue;
use serde::{Deserialize, Serialize};

pub const MIN_COHORT_SAMPLES: usize = 2_000;
pub const MAX_COHORT_SAMPLES: usize = 8_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SampleSpec {
    pub cohort_id: String,
    pub sample_id: String,
    pub fastq_uri: String,
    pub reference_genome: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CohortInput {
    pub cohort_id: String,
    pub samples: Vec<SampleSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlignedReads {
    pub sample_id: String,
    pub bam_uri: String,
    pub mapped_reads: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityMetrics {
    pub sample_id: String,
    pub mean_coverage: f32,
    pub q30_percent: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallVariantsInput {
    pub cohort_id: String,
    pub sample_id: String,
    /// The output of the `align_reads` node of the same sample.
    pub aligned: NodeValue<AlignedReads>,
    /// The output of the `compute_qc` node of the same sample.
    pub quality: NodeValue<QualityMetrics>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SampleVariantReport {
    pub cohort_id: String,
    pub sample_id: String,
    pub vcf_uri: String,
    pub variant_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalizeCohortInput {
    pub cohort_id: String,
    pub total_samples: u32,
    pub quorum_required: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CohortSummaryOutput {
    pub cohort_id: String,
    pub total_samples: u32,
    pub quorum_required: u32,
    pub completed_samples: u32,
    pub manifest_uri: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateSampleCollision {
    pub sample_id: String,
    pub first_position: usize,
    pub first_fastq_uri: String,
    pub duplicate_position: usize,
    pub duplicate_fastq_uri: String,
}

#[derive(Debug, Clone)]
pub enum CohortValidationError {
    SampleCountOutOfRange {
        count: usize,
        min: usize,
        max: usize,
    },
    DuplicateSampleIds {
        collisions: Vec<DuplicateSampleCollision>,
    },
}

#[derive(Debug, Clone)]
pub struct StartedCohortRun {
    pub run_id_text: String,
    /// The cohort key named a run of an earlier, equal start: this call started nothing.
    pub already_started: bool,
}

#[derive(Debug, Clone)]
pub struct QuarantinedChildInfo {
    pub child_run_id: String,
    pub reason: String,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub struct CohortTreeInspection {
    pub root_run_id: String,
    pub root_state: String,
    pub total_children: u32,
    pub completed_children: u32,
    pub active_children: u32,
    pub cancelled_children: u32,
    pub quarantined_children: Vec<QuarantinedChildInfo>,
    /// Sample runs of this cohort that hold one of the 50 places.
    pub samples_holding_place: u32,
    /// Sample runs of this cohort that wait in order for a place.
    pub samples_waiting_for_place: u32,
}

/// What the cancel did to the root run.
#[derive(Debug, Clone)]
pub enum RootStop {
    /// The cancel was recorded by this call.
    CancelApplied,
    /// An earlier cancel was already recorded; this call changed nothing.
    CancelAlreadyApplied,
    /// The root run had already ended.
    AlreadyEnded,
}

#[derive(Debug, Clone)]
pub struct TreeStopReport {
    pub root_run_id: String,
    pub root: RootStop,
    pub kept_completed_children: Vec<String>,
    pub stopped_or_stopping_children: Vec<String>,
}

#[derive(Debug, Clone)]
pub enum GenomicsOpsError {
    Validation(CohortValidationError),
    /// The cohort key names a run that was started from another sample list.
    CohortStartedWithOtherSamples {
        existing_run_id: String,
    },
    Refused {
        code: String,
        retry_guidance: String,
        detail: Option<String>,
    },
}

/// Validates a cohort submission BEFORE starting any run:
/// enforces the 2,000..=8,000 sample range and rejects duplicate sample IDs naming both entries.
pub fn validate_cohort_input(
    cohort_id: String,
    samples: Vec<SampleSpec>,
) -> Result<CohortInput, CohortValidationError> {
    if samples.len() < MIN_COHORT_SAMPLES || samples.len() > MAX_COHORT_SAMPLES {
        return Err(CohortValidationError::SampleCountOutOfRange {
            count: samples.len(),
            min: MIN_COHORT_SAMPLES,
            max: MAX_COHORT_SAMPLES,
        });
    }

    let mut seen: HashMap<&str, (usize, &str)> = HashMap::with_capacity(samples.len());
    let mut collisions = Vec::new();
    for (idx, sample) in samples.iter().enumerate() {
        if let Some(&(first_idx, first_uri)) = seen.get(sample.sample_id.as_str()) {
            collisions.push(DuplicateSampleCollision {
                sample_id: sample.sample_id.clone(),
                first_position: first_idx,
                first_fastq_uri: first_uri.to_string(),
                duplicate_position: idx,
                duplicate_fastq_uri: sample.fastq_uri.clone(),
            });
        } else {
            seen.insert(sample.sample_id.as_str(), (idx, sample.fastq_uri.as_str()));
        }
    }

    if !collisions.is_empty() {
        return Err(CohortValidationError::DuplicateSampleIds { collisions });
    }

    Ok(CohortInput { cohort_id, samples })
}

pub fn cohort_start_key(cohort_id: &str) -> String {
    format!("genomics:cohort:{cohort_id}")
}
