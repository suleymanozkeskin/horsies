//! Render the producer metrics of the core's metric catalog as
//! `_catalog/producer_metrics.py`: the names, units, help text, label
//! attribute keys, closed call result values, and duration bucket bounds of
//! `perennial.task.sent`, `perennial.task.send.duration`,
//! `perennial.workflow.started`, and `perennial.workflow.start.duration`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::telemetry::catalog::{
    seconds_text, MetricId, MetricKind, MetricSpec, Recorder,
};
use perennial_core::telemetry::labels::{
    group_texts, CallResult, LabelName, LabelValue, LabelValues,
};

use crate::python_text::{docstring, string_literal, GENERATED_HEADER};

/// The file name of the module inside `_catalog`.
pub const PRODUCER_METRICS_MODULE_FILE: &str = "producer_metrics.py";

const MODULE_DOC: &str = "The producer metrics of the metric catalog of perennial-core: the task\n\
     send and workflow start metrics that a producer records with the user's\n\
     OpenTelemetry meter, the attribute keys of their labels, and the bucket\n\
     bounds of the durations in seconds.";

const SENT_LABELS: [LabelName; 3] = [LabelName::Task, LabelName::Queue, LabelName::Result];
const SEND_DURATION_LABELS: [LabelName; 1] = [LabelName::Queue];
const STARTED_LABELS: [LabelName; 2] = [LabelName::Workflow, LabelName::Result];
const START_DURATION_LABELS: [LabelName; 1] = [LabelName::Workflow];

struct Constant {
    name: &'static str,
    value: String,
    doc: &'static str,
}

/// The text of `_catalog/producer_metrics.py`.
///
/// Panics: a producer metric entry in the core catalog changed kind or labels
/// in a way this generator does not follow.
pub fn render_producer_metrics_module() -> String {
    let sent = producer_spec(MetricId::TaskSent, &SENT_LABELS);
    let send_duration = producer_spec(MetricId::TaskSendDuration, &SEND_DURATION_LABELS);
    let started = producer_spec(MetricId::WorkflowStarted, &STARTED_LABELS);
    let start_duration = producer_spec(MetricId::WorkflowStartDuration, &START_DURATION_LABELS);
    let send_bounds = histogram_bounds_tuple(send_duration);
    let start_bounds = histogram_bounds_tuple(start_duration);
    assert_counter(sent);
    assert_counter(started);

    let call_results = call_result_texts();
    let ok_pos = usize::try_from(CallResult::Ok.position()).expect("position fits usize");
    let ok_text = call_results[ok_pos];
    let results_tuple = format!(
        "({},)",
        call_results
            .iter()
            .map(|text| string_literal(text))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let constants = build_constants(
        sent,
        send_duration,
        &send_bounds,
        started,
        start_duration,
        &start_bounds,
        ok_text,
        &results_tuple,
    );
    render_module(&constants)
}

#[expect(
    clippy::too_many_lines,
    reason = "Flat constant table listing every generated producer metric constant"
)]
fn build_constants(
    sent: &MetricSpec,
    send_duration: &MetricSpec,
    send_bounds: &str,
    started: &MetricSpec,
    start_duration: &MetricSpec,
    start_bounds: &str,
    ok_text: &str,
    results_tuple: &str,
) -> Vec<Constant> {
    vec![
        Constant {
            name: "TASK_SENT_NAME",
            value: string_literal(sent.name),
            doc: "The name of the counter of task sends.",
        },
        Constant {
            name: "TASK_SENT_UNIT",
            value: string_literal(sent.unit.symbol()),
            doc: "The unit of the counter of task sends.",
        },
        Constant {
            name: "TASK_SENT_DESCRIPTION",
            value: string_literal(sent.help),
            doc: "The description of the counter of task sends.",
        },
        Constant {
            name: "TASK_SEND_DURATION_NAME",
            value: string_literal(send_duration.name),
            doc: "The name of the histogram of task send durations.",
        },
        Constant {
            name: "TASK_SEND_DURATION_UNIT",
            value: string_literal(send_duration.unit.symbol()),
            doc: "The unit of the histogram of task send durations.",
        },
        Constant {
            name: "TASK_SEND_DURATION_DESCRIPTION",
            value: string_literal(send_duration.help),
            doc: "The description of the histogram of task send durations.",
        },
        Constant {
            name: "TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS",
            value: send_bounds.to_owned(),
            doc: "The upper bounds of the buckets of task send durations, in seconds.",
        },
        Constant {
            name: "WORKFLOW_STARTED_NAME",
            value: string_literal(started.name),
            doc: "The name of the counter of workflow starts.",
        },
        Constant {
            name: "WORKFLOW_STARTED_UNIT",
            value: string_literal(started.unit.symbol()),
            doc: "The unit of the counter of workflow starts.",
        },
        Constant {
            name: "WORKFLOW_STARTED_DESCRIPTION",
            value: string_literal(started.help),
            doc: "The description of the counter of workflow starts.",
        },
        Constant {
            name: "WORKFLOW_START_DURATION_NAME",
            value: string_literal(start_duration.name),
            doc: "The name of the histogram of workflow start durations.",
        },
        Constant {
            name: "WORKFLOW_START_DURATION_UNIT",
            value: string_literal(start_duration.unit.symbol()),
            doc: "The unit of the histogram of workflow start durations.",
        },
        Constant {
            name: "WORKFLOW_START_DURATION_DESCRIPTION",
            value: string_literal(start_duration.help),
            doc: "The description of the histogram of workflow start durations.",
        },
        Constant {
            name: "WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS",
            value: start_bounds.to_owned(),
            doc: "The upper bounds of the buckets of workflow start durations, in seconds.",
        },
        Constant {
            name: "TASK_ATTRIBUTE",
            value: string_literal(LabelName::Task.attribute_key()),
            doc: "The attribute key of the task name label.",
        },
        Constant {
            name: "WORKFLOW_ATTRIBUTE",
            value: string_literal(LabelName::Workflow.attribute_key()),
            doc: "The attribute key of the workflow name label.",
        },
        Constant {
            name: "QUEUE_ATTRIBUTE",
            value: string_literal(LabelName::Queue.attribute_key()),
            doc: "The attribute key of the queue label.",
        },
        Constant {
            name: "RESULT_ATTRIBUTE",
            value: string_literal(LabelName::Result.attribute_key()),
            doc: "The attribute key of the call result label.",
        },
        Constant {
            name: "SEND_OK_RESULT",
            value: string_literal(ok_text),
            doc: "The result label value of a send or start that succeeded.",
        },
        Constant {
            name: "CALL_RESULT_VALUES",
            value: results_tuple.to_owned(),
            doc: "The closed set of values for the call result label.",
        },
    ]
}

fn assert_counter(spec: &MetricSpec) {
    assert!(
        matches!(spec.kind, MetricKind::Counter),
        "{} is recorded as a counter",
        spec.name
    );
}

fn histogram_bounds_tuple(spec: &MetricSpec) -> String {
    let bounds = match spec.kind {
        MetricKind::Histogram(bounds) => bounds,
        MetricKind::Counter | MetricKind::Gauge => {
            panic!(
                "{} is recorded as a histogram, not {:?}",
                spec.name, spec.kind
            )
        }
    };
    let bound_texts: Vec<String> = bounds.iter().map(|bound| seconds_text(*bound)).collect();
    format!("({},)", bound_texts.join(", "))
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

fn producer_spec(id: MetricId, labels: &[LabelName]) -> &'static MetricSpec {
    let spec = id.spec();
    assert!(
        matches!(spec.recorder, Recorder::Producer),
        "{} is a producer metric",
        spec.name
    );
    let names: Vec<LabelName> = spec.labels.iter().map(|label| label.name).collect();
    assert_eq!(
        names, labels,
        "the labels of {} that the Python client records",
        spec.name
    );
    spec
}

fn render_module(constants: &[Constant]) -> String {
    let mut text = format!("{GENERATED_HEADER}\n");
    if let Some(doc) = docstring(MODULE_DOC, "") {
        text.push_str(&doc);
    }
    text.push_str(
        "\nfrom __future__ import annotations\n\nfrom typing import Final\n\n__all__ = [\n",
    );
    for constant in constants {
        text.push_str(&format!("    {},\n", string_literal(constant.name)));
    }
    text.push_str("]\n");
    for constant in constants {
        text.push_str(&format!(
            "\n{}: Final = {}\n",
            constant.name, constant.value
        ));
        if let Some(doc) = docstring(constant.doc, "") {
            text.push_str(&doc);
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_module_holds_the_catalog_values_of_the_producer_metrics() {
        let rendered = render_producer_metrics_module();
        for line in [
            "TASK_SENT_NAME: Final = 'perennial.task.sent'",
            "TASK_SENT_UNIT: Final = '1'",
            "TASK_SEND_DURATION_NAME: Final = 'perennial.task.send.duration'",
            "TASK_SEND_DURATION_UNIT: Final = 's'",
            "WORKFLOW_STARTED_NAME: Final = 'perennial.workflow.started'",
            "WORKFLOW_STARTED_UNIT: Final = '1'",
            "WORKFLOW_START_DURATION_NAME: Final = 'perennial.workflow.start.duration'",
            "WORKFLOW_START_DURATION_UNIT: Final = 's'",
            "TASK_ATTRIBUTE: Final = 'perennial.task.name'",
            "WORKFLOW_ATTRIBUTE: Final = 'perennial.workflow.name'",
            "QUEUE_ATTRIBUTE: Final = 'perennial.queue'",
            "RESULT_ATTRIBUTE: Final = 'perennial.result'",
            "SEND_OK_RESULT: Final = 'ok'",
        ] {
            assert!(rendered.contains(&format!("\n{line}\n")), "{line}");
        }
        assert!(rendered.contains(&format!(
            "\nTASK_SENT_DESCRIPTION: Final = {}\n",
            string_literal(MetricId::TaskSent.spec().help)
        )));
    }

    #[test]
    fn the_bounds_are_the_catalog_bounds_in_seconds() {
        let rendered = render_producer_metrics_module();
        let MetricKind::Histogram(bounds) = MetricId::TaskSendDuration.spec().kind else {
            panic!("the send duration is a histogram");
        };
        let texts: Vec<String> = bounds.iter().map(|bound| seconds_text(*bound)).collect();
        assert!(rendered.contains(&format!(
            "\nTASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS: Final = ({},)\n",
            texts.join(", ")
        )));
        assert!(rendered.contains("(0.001, 0.005, 0.01,"));
        assert!(rendered.contains(", 60,)\n"));
    }

    #[test]
    fn each_constant_is_listed_once_in_all() {
        let rendered = render_producer_metrics_module();
        let all_block = rendered
            .split("__all__ = [\n")
            .nth(1)
            .and_then(|rest| rest.split("]\n").next())
            .expect("the module has __all__");
        let listed: Vec<&str> = all_block.lines().map(str::trim).collect();
        assert_eq!(listed.len(), 20);
        for name in listed {
            let name = name.trim_end_matches(',').trim_matches('\'');
            assert_eq!(
                rendered.matches(&format!("\n{name}: Final = ")).count(),
                1,
                "{name}"
            );
        }
    }
}
