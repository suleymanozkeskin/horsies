//! The Prometheus text exposition (format 0.0.4) of a registry.
//!
//! - One `# HELP` and one `# TYPE` line per metric, then its series.
//! - The metrics in the order of their Prometheus names; the series of a
//!   metric in the order of their label values, label by label. The same
//!   values give the same text.
//! - The labels of a line in the label order of the catalog; `le` last.
//! - A label value escapes `\`, `"` and the line feed; a help text escapes
//!   `\` and the line feed.
//! - A histogram series gives one `_bucket` line per bound (cumulative),
//!   `le="+Inf"`, `_sum` (seconds) and `_count`. `+Inf` and `_count` are
//!   the same number.

use std::fmt::Write as _;
use std::time::Duration;

use crate::telemetry::catalog::{MetricKind, MetricSpec};
use crate::telemetry::registry::{FamilySnapshot, Registry, SampleValue, SeriesSnapshot};

/// The `Content-Type` of the text exposition.
pub const PROMETHEUS_TEXT_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The text exposition of `registry`.
pub fn render(registry: &Registry) -> String {
    render_snapshot(registry.snapshot())
}

/// The text exposition of the metrics of `families`.
pub fn render_snapshot(families: Vec<FamilySnapshot>) -> String {
    let mut named: Vec<(String, FamilySnapshot)> = families
        .into_iter()
        .map(|family| (family.metric.spec().prometheus_name(), family))
        .collect();
    named.sort_by(|left, right| left.0.cmp(&right.0));
    let mut text = String::with_capacity(4096);
    let mut base_labels = String::with_capacity(128);
    for (name, family) in named {
        render_family(&mut text, &mut base_labels, &name, family);
    }
    text
}

fn render_family(text: &mut String, base_labels: &mut String, name: &str, family: FamilySnapshot) {
    let spec = family.metric.spec();
    text.push_str("# HELP ");
    text.push_str(name);
    text.push(' ');
    push_escaped_help(text, spec.help);
    text.push('\n');
    text.push_str("# TYPE ");
    text.push_str(name);
    text.push(' ');
    text.push_str(spec.kind.prometheus_type());
    text.push('\n');
    let mut series = family.series;
    series.sort_by(|left, right| left.label_texts.cmp(&right.label_texts));
    for one in series {
        render_series(text, base_labels, name, spec, one);
    }
}

fn fill_base_labels(out: &mut String, spec: &MetricSpec, label_texts: &[String]) {
    out.clear();
    for (index, (label, value)) in spec.labels.iter().zip(label_texts.iter()).enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(label.name.prometheus_name());
        out.push_str("=\"");
        push_escaped_label_value(out, value);
        out.push('"');
    }
}

fn push_label_block(text: &mut String, base_labels: &str, le: Option<&str>) {
    match (base_labels.is_empty(), le) {
        (true, None) => {}
        (false, None) => {
            text.push('{');
            text.push_str(base_labels);
            text.push('}');
        }
        (true, Some(bound)) => {
            text.push_str("{le=\"");
            text.push_str(bound);
            text.push_str("\"}");
        }
        (false, Some(bound)) => {
            text.push('{');
            text.push_str(base_labels);
            text.push_str(",le=\"");
            text.push_str(bound);
            text.push_str("\"}");
        }
    }
}

fn push_seconds(out: &mut String, duration: Duration) {
    let nanos = duration.as_nanos();
    let secs = nanos / 1_000_000_000;
    let frac = nanos % 1_000_000_000;
    if frac == 0 {
        let _written = write!(out, "{secs}");
        return;
    }
    let mut digits = [0u8; 9];
    let mut rem = frac;
    for slot in digits.iter_mut().rev() {
        *slot = b'0' + (rem % 10) as u8;
        rem /= 10;
    }
    let mut end = 9usize;
    while end > 0 && digits[end - 1] == b'0' {
        end -= 1;
    }
    let _written = write!(out, "{secs}.");
    out.push_str(std::str::from_utf8(&digits[..end]).unwrap_or(""));
}

fn render_series(
    text: &mut String,
    base_labels: &mut String,
    name: &str,
    spec: &MetricSpec,
    series: SeriesSnapshot,
) {
    fill_base_labels(base_labels, spec, &series.label_texts);
    match (series.value, spec.kind) {
        (SampleValue::Counter(count), _) => {
            text.push_str(name);
            push_label_block(text, base_labels, None);
            let _written = writeln!(text, " {count}");
        }
        (SampleValue::Gauge(value), _) => {
            text.push_str(name);
            push_label_block(text, base_labels, None);
            text.push(' ');
            push_gauge_text(text, value);
            text.push('\n');
        }
        (
            SampleValue::Histogram {
                buckets,
                sum_micros,
            },
            MetricKind::Histogram(bounds),
        ) => render_histogram(text, name, base_labels, bounds, &buckets, sum_micros),
        (SampleValue::Histogram { .. }, MetricKind::Counter | MetricKind::Gauge) => {
            unreachable!("a histogram series belongs to a histogram metric")
        }
    }
}

fn render_histogram(
    text: &mut String,
    name: &str,
    base_labels: &str,
    bounds: &[Duration],
    buckets: &[u64],
    sum_micros: u64,
) {
    let mut cumulative: u64 = 0;
    for (bound, count) in bounds.iter().zip(buckets) {
        cumulative = cumulative.saturating_add(*count);
        text.push_str(name);
        text.push_str("_bucket{");
        if !base_labels.is_empty() {
            text.push_str(base_labels);
            text.push(',');
        }
        text.push_str("le=\"");
        push_seconds(text, *bound);
        let _written = writeln!(text, "\"}} {cumulative}");
    }
    let total: u64 = buckets
        .iter()
        .fold(0_u64, |total, count| total.saturating_add(*count));
    text.push_str(name);
    text.push_str("_bucket");
    push_label_block(text, base_labels, Some("+Inf"));
    let _written = writeln!(text, " {total}");

    text.push_str(name);
    text.push_str("_sum");
    push_label_block(text, base_labels, None);
    text.push(' ');
    push_seconds(text, Duration::from_micros(sum_micros));
    text.push('\n');

    text.push_str(name);
    text.push_str("_count");
    push_label_block(text, base_labels, None);
    let _written = writeln!(text, " {total}");
}

fn push_escaped_label_value(escaped: &mut String, value: &str) {
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
}

fn push_escaped_help(escaped: &mut String, help: &str) {
    for character in help.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
}

fn push_gauge_text(out: &mut String, value: f64) {
    match (
        value.is_nan(),
        value.is_infinite(),
        value.is_sign_positive(),
    ) {
        (true, _, _) => out.push_str("NaN"),
        (false, true, true) => out.push_str("+Inf"),
        (false, true, false) => out.push_str("-Inf"),
        (false, false, _) => {
            let _written = write!(out, "{value}");
        }
    }
}

/// A label value with `\`, `"` and the line feed escaped.
pub fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    push_escaped_label_value(&mut escaped, value);
    escaped
}

/// A help text with `\` and the line feed escaped.
pub fn escape_help(help: &str) -> String {
    let mut escaped = String::with_capacity(help.len());
    push_escaped_help(&mut escaped, help);
    escaped
}

/// A gauge value: `NaN`, `+Inf`, `-Inf`, or the shortest decimal text that
/// reads back as the same `f64`.
pub fn gauge_text(value: f64) -> String {
    let mut out = String::new();
    push_gauge_text(&mut out, value);
    out
}

#[cfg(test)]
mod allocation_tests {
    use super::*;
    use crate::telemetry::catalog::seconds_text;

    #[test]
    fn push_seconds_matches_seconds_text() {
        for duration in [
            Duration::ZERO,
            Duration::from_millis(5),
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_micros(1_234_567),
            Duration::from_secs(60),
        ] {
            let mut buf = String::new();
            push_seconds(&mut buf, duration);
            assert_eq!(buf, seconds_text(duration), "{duration:?}");
        }
    }

    #[test]
    fn render_histogram_streams_into_buffer_with_zero_allocs() {
        let bounds = [
            Duration::from_millis(1),
            Duration::from_millis(5),
            Duration::from_millis(10),
            Duration::from_millis(25),
            Duration::from_millis(50),
            Duration::from_millis(100),
            Duration::from_millis(250),
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(5),
            Duration::from_secs(10),
            Duration::from_secs(30),
        ];
        let buckets = [1u64; 12];
        let mut text = String::with_capacity(4096);
        let base_labels = "queue=\"default\",task=\"charge\",result=\"ok\"";

        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        render_histogram(
            &mut text,
            "perennial_task_duration_seconds",
            base_labels,
            &bounds,
            &buckets,
            12_345_678,
        );
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(
            after - before,
            0,
            "render_histogram allocated {} heap blocks into pre-sized buffer (expected 0)",
            after - before
        );
        assert!(text.contains("perennial_task_duration_seconds_bucket{queue=\"default\",task=\"charge\",result=\"ok\",le=\"0.001\"} 1\n"));
        assert!(text.contains("perennial_task_duration_seconds_bucket{queue=\"default\",task=\"charge\",result=\"ok\",le=\"+Inf\"} 12\n"));
        assert!(text.contains("perennial_task_duration_seconds_sum{queue=\"default\",task=\"charge\",result=\"ok\"} 12.345678\n"));
        assert!(text.contains("perennial_task_duration_seconds_count{queue=\"default\",task=\"charge\",result=\"ok\"} 12\n"));
    }
}
