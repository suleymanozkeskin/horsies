//! Renders `src/_catalog/producer_metrics.ts`: the names, units, descriptions,
//! label attribute keys, closed call result values, and duration bucket bounds
//! of `perennial.task.sent`, `perennial.task.send.duration`,
//! `perennial.workflow.started`, and `perennial.workflow.start.duration`.

use std::time::Duration;

use perennial_core::telemetry::catalog::{
    seconds_text, MetricId, MetricKind, MetricSpec, Recorder,
};
use perennial_core::telemetry::labels::{
    group_texts, CallResult, LabelName, LabelValue, LabelValues,
};

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{integer_literal, module_text, string_literal};

/// The stem of the module in the catalog folder.
pub const PRODUCER_METRICS_MODULE: &str = "producer_metrics";

const SENT_LABELS: [LabelName; 3] = [LabelName::Task, LabelName::Queue, LabelName::Result];
const SEND_DURATION_LABELS: [LabelName; 1] = [LabelName::Queue];
const STARTED_LABELS: [LabelName; 2] = [LabelName::Workflow, LabelName::Result];
const START_DURATION_LABELS: [LabelName; 1] = [LabelName::Workflow];

/// The generated `producer_metrics.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(
        PRODUCER_METRICS_MODULE,
        render_producer_metrics_module(),
    )]
}

/// Render the full text of `producer_metrics.ts`. Pure.
pub fn render_producer_metrics_module() -> String {
    let sent = producer_spec(MetricId::TaskSent, &SENT_LABELS);
    let send_duration = producer_spec(MetricId::TaskSendDuration, &SEND_DURATION_LABELS);
    let started = producer_spec(MetricId::WorkflowStarted, &STARTED_LABELS);
    let start_duration = producer_spec(MetricId::WorkflowStartDuration, &START_DURATION_LABELS);
    assert_counter(sent);
    assert_counter(started);
    let send_bounds = histogram_bounds(send_duration);
    let start_bounds = histogram_bounds(start_duration);

    let call_results = call_result_texts();
    let ok_pos = usize::try_from(CallResult::Ok.position()).expect("position fits usize");
    let ok_text = call_results[ok_pos];

    let sections = [
        string_constant("TASK_SENT_NAME", sent.name),
        string_constant("TASK_SENT_UNIT", sent.unit.symbol()),
        string_constant("TASK_SENT_DESCRIPTION", sent.help),
        string_constant("TASK_SEND_DURATION_NAME", send_duration.name),
        string_constant("TASK_SEND_DURATION_UNIT", send_duration.unit.symbol()),
        string_constant("TASK_SEND_DURATION_DESCRIPTION", send_duration.help),
        seconds_array_constant("TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS", send_bounds),
        string_constant("WORKFLOW_STARTED_NAME", started.name),
        string_constant("WORKFLOW_STARTED_UNIT", started.unit.symbol()),
        string_constant("WORKFLOW_STARTED_DESCRIPTION", started.help),
        string_constant("WORKFLOW_START_DURATION_NAME", start_duration.name),
        string_constant("WORKFLOW_START_DURATION_UNIT", start_duration.unit.symbol()),
        string_constant("WORKFLOW_START_DURATION_DESCRIPTION", start_duration.help),
        seconds_array_constant(
            "WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS",
            start_bounds,
        ),
        string_constant("TASK_ATTRIBUTE", LabelName::Task.attribute_key()),
        string_constant("WORKFLOW_ATTRIBUTE", LabelName::Workflow.attribute_key()),
        string_constant("QUEUE_ATTRIBUTE", LabelName::Queue.attribute_key()),
        string_constant("RESULT_ATTRIBUTE", LabelName::Result.attribute_key()),
        string_constant("SEND_OK_RESULT", ok_text),
        call_results_const(&call_results),
        "export type CallResultValue = (typeof CALL_RESULT_VALUES)[number];".to_owned(),
    ];
    module_text(&sections)
}

fn producer_spec(id: MetricId, labels: &[LabelName]) -> &'static MetricSpec {
    let spec = id.spec();
    match spec.recorder {
        Recorder::Producer => {}
        Recorder::Worker | Recorder::FleetCollector => panic!(
            "{} is recorded by the {}, not by the producer",
            spec.name,
            spec.recorder.as_str()
        ),
    }
    let names: Vec<LabelName> = spec.labels.iter().map(|label| label.name).collect();
    assert_eq!(
        names, labels,
        "the labels of {} that the TypeScript client records",
        spec.name
    );
    spec
}

fn assert_counter(spec: &MetricSpec) {
    match spec.kind {
        MetricKind::Counter => {}
        MetricKind::Gauge | MetricKind::Histogram(_) => panic!(
            "{} is recorded as a counter, not as {:?}",
            spec.name, spec.kind
        ),
    }
}

fn histogram_bounds(spec: &MetricSpec) -> &'static [Duration] {
    match spec.kind {
        MetricKind::Histogram(bounds) => bounds,
        MetricKind::Counter | MetricKind::Gauge => panic!(
            "{} is recorded as a histogram, not as {:?}",
            spec.name, spec.kind
        ),
    }
}

fn call_result_texts() -> Vec<&'static str> {
    match <CallResult as LabelValue>::VALUES {
        LabelValues::Fixed(groups) => group_texts(groups),
        LabelValues::Declared(_)
        | LabelValues::FixedThenDeclared(_, _)
        | LabelValues::OneProcessValue(_) => {
            panic!("CallResult has a fixed label value set")
        }
    }
}

fn string_constant(name: &str, text: &str) -> String {
    format!("export const {name} = {};", string_literal(text))
}

fn seconds_array_constant(name: &str, bounds: &[Duration]) -> String {
    let mut text = format!("export const {name}: ReadonlyArray<number> = Object.freeze([\n");
    for bound in bounds {
        text.push_str("  ");
        text.push_str(&bucket_bound_literal(*bound));
        text.push_str(",\n");
    }
    text.push_str("]);");
    text
}

fn call_results_const(values: &[&str]) -> String {
    let mut text = String::from("export const CALL_RESULT_VALUES = [\n");
    for value in values {
        text.push_str(&format!("  {},\n", string_literal(value)));
    }
    text.push_str("] as const;");
    text
}

fn bucket_bound_literal(bound: Duration) -> String {
    let decimal = seconds_text(bound);
    let read_back: f64 = decimal
        .parse()
        .expect("the seconds text of a bound is a decimal number");
    assert_eq!(
        read_back.to_string(),
        decimal,
        "the bucket bound {decimal} s does not read back as the same number"
    );
    let whole_seconds = integer_literal(i128::from(bound.as_secs()));
    match decimal.split_once('.') {
        Some((_whole_digits, fraction)) => format!("{whole_seconds}.{fraction}"),
        None => whole_seconds,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producer_metrics_emits_all_four_metrics_labels_and_bounds() {
        let rendered = render_producer_metrics_module();
        for line in [
            "export const TASK_SENT_NAME = \"perennial.task.sent\";",
            "export const TASK_SENT_UNIT = \"1\";",
            "export const TASK_SEND_DURATION_NAME = \"perennial.task.send.duration\";",
            "export const TASK_SEND_DURATION_UNIT = \"s\";",
            "export const WORKFLOW_STARTED_NAME = \"perennial.workflow.started\";",
            "export const WORKFLOW_STARTED_UNIT = \"1\";",
            "export const WORKFLOW_START_DURATION_NAME = \"perennial.workflow.start.duration\";",
            "export const WORKFLOW_START_DURATION_UNIT = \"s\";",
            "export const TASK_ATTRIBUTE = \"perennial.task.name\";",
            "export const WORKFLOW_ATTRIBUTE = \"perennial.workflow.name\";",
            "export const QUEUE_ATTRIBUTE = \"perennial.queue\";",
            "export const RESULT_ATTRIBUTE = \"perennial.result\";",
            "export const SEND_OK_RESULT = \"ok\";",
            "export const CALL_RESULT_VALUES = [",
            "export type CallResultValue = (typeof CALL_RESULT_VALUES)[number];",
        ] {
            assert!(rendered.contains(line), "missing {line}");
        }
    }

    #[test]
    fn a_bound_groups_its_whole_seconds_and_keeps_its_fraction() {
        assert_eq!(bucket_bound_literal(Duration::from_millis(5)), "0.005");
        assert_eq!(bucket_bound_literal(Duration::from_secs(7_200)), "7200");
        assert_eq!(bucket_bound_literal(Duration::from_secs(86_400)), "86_400");
        assert_eq!(
            bucket_bound_literal(Duration::new(12_345, 678_900_000)),
            "12_345.6789"
        );
    }
}
