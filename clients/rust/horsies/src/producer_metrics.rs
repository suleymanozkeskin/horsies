//! OpenTelemetry producer metrics using the core metric catalog.
//!
//! Records `horsies.task.sent`, `horsies.task.send.duration`,
//! `horsies.workflow.started`, and `horsies.workflow.start.duration` through the
//! caller's global meter (`opentelemetry::global::meter("horsies")`).

use std::time::{Duration, Instant};

use horsies_core::telemetry::catalog::{COMPACT_BUCKET_BOUNDS, MetricId};
use horsies_core::telemetry::labels::{CallResult, LabelName};
use opentelemetry::{KeyValue, global};

/// Catalog fallback label for a task or workflow name that is not registered.
pub(crate) const UNREGISTERED_NAME: &str = "(unregistered)";

/// Catalog fallback label for a queue name that is not known.
pub(crate) const UNKNOWN_QUEUE: &str = "(unknown)";

/// The catalog text of a `CallResult` label value.
pub(crate) fn call_result_label(result: CallResult) -> &'static str {
    match result {
        CallResult::Ok => "ok",
        CallResult::KeyConflict => "KEY_CONFLICT",
        CallResult::RunLimitFull => "RUN_LIMIT_FULL",
        CallResult::OutcomeUnknown => "OUTCOME_UNKNOWN",
        CallResult::InvalidCall => "INVALID_CALL",
        CallResult::DeployError => "DEPLOY_ERROR",
        CallResult::TransientError => "TRANSIENT_ERROR",
        CallResult::AttemptLostClaim => "ATTEMPT_LOST_CLAIM",
    }
}

fn compact_bounds_seconds() -> Vec<f64> {
    COMPACT_BUCKET_BOUNDS
        .iter()
        .map(Duration::as_secs_f64)
        .collect()
}

/// Records one task send (or batch send) and its duration.
pub(crate) fn record_task_send(
    task_name: &'static str,
    queue_name: &'static str,
    result: CallResult,
    started_at: Instant,
) {
    let meter = global::meter("horsies");
    let sent_spec = MetricId::TaskSent.spec();
    let dur_spec = MetricId::TaskSendDuration.spec();
    let elapsed_secs = started_at.elapsed().as_secs_f64();

    meter
        .u64_counter(sent_spec.name)
        .with_unit(sent_spec.unit.symbol())
        .with_description(sent_spec.help)
        .build()
        .add(
            1,
            &[
                KeyValue::new(LabelName::Task.attribute_key(), task_name),
                KeyValue::new(LabelName::Queue.attribute_key(), queue_name),
                KeyValue::new(LabelName::Result.attribute_key(), call_result_label(result)),
            ],
        );

    meter
        .f64_histogram(dur_spec.name)
        .with_unit(dur_spec.unit.symbol())
        .with_description(dur_spec.help)
        .with_boundaries(compact_bounds_seconds())
        .build()
        .record(
            elapsed_secs,
            &[KeyValue::new(LabelName::Queue.attribute_key(), queue_name)],
        );
}

/// Records one workflow start (or batch start) and its duration.
pub(crate) fn record_workflow_start(
    workflow_name: &'static str,
    result: CallResult,
    started_at: Instant,
) {
    let meter = global::meter("horsies");
    let started_spec = MetricId::WorkflowStarted.spec();
    let dur_spec = MetricId::WorkflowStartDuration.spec();
    let elapsed_secs = started_at.elapsed().as_secs_f64();

    meter
        .u64_counter(started_spec.name)
        .with_unit(started_spec.unit.symbol())
        .with_description(started_spec.help)
        .build()
        .add(
            1,
            &[
                KeyValue::new(LabelName::Workflow.attribute_key(), workflow_name),
                KeyValue::new(LabelName::Result.attribute_key(), call_result_label(result)),
            ],
        );

    meter
        .f64_histogram(dur_spec.name)
        .with_unit(dur_spec.unit.symbol())
        .with_description(dur_spec.help)
        .with_boundaries(compact_bounds_seconds())
        .build()
        .record(
            elapsed_secs,
            &[KeyValue::new(
                LabelName::Workflow.attribute_key(),
                workflow_name,
            )],
        );
}

#[cfg(test)]
mod tests {
    use horsies_core::telemetry::labels::{DeclaredSource, LabelValue, LabelValues, group_texts};

    use super::*;

    #[test]
    fn fallback_constants_and_call_result_labels_match_core_catalog() {
        assert_eq!(UNREGISTERED_NAME, DeclaredSource::TaskNames.fallback());
        assert_eq!(UNREGISTERED_NAME, DeclaredSource::WorkflowNames.fallback());
        assert_eq!(UNKNOWN_QUEUE, DeclaredSource::QueueNames.fallback());

        let LabelValues::Fixed(groups) = CallResult::VALUES else {
            panic!("CallResult::VALUES must be fixed");
        };
        let expected = group_texts(groups);
        let actual: Vec<&'static str> = CallResult::ALL
            .iter()
            .copied()
            .map(call_result_label)
            .collect();
        assert_eq!(actual, expected);
    }
}
