//! The series of a registry, for the tests.

use crate::telemetry::catalog::MetricId;
use crate::telemetry::registry::{Registry, SampleValue};

/// The series of `metric` in `registry`: the label texts and the value of
/// each, sorted by label texts.
pub(crate) fn series_of(registry: &Registry, metric: MetricId) -> Vec<(Vec<String>, SampleValue)> {
    let mut series: Vec<(Vec<String>, SampleValue)> = registry
        .snapshot()
        .into_iter()
        .find(|family| family.metric == metric)
        .expect("the registry holds the metric")
        .series
        .into_iter()
        .map(|series| (series.label_texts, series.value))
        .collect();
    series.sort_by(|left, right| left.0.cmp(&right.0));
    series
}
