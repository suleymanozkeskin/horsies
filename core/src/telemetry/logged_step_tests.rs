//! The two step fields of a log record.

use tracing::Level;
use uuid::Uuid;

use super::logs::{LogFormat, LogSubscriber};
use super::logs_tests::SharedBuffer;
use crate::core::id_texts::WorkflowRunIdText;
use crate::core::logged_step::LoggedStep;
use crate::events::StepNumber;
use crate::worker::executor::protocol::RunWorkflow;

const RUN: Uuid = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0007);
const ROOT: Uuid = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0009);

/// The two step fields of the JSON line of a record about `step`.
fn fields_in_the_line(step: LoggedStep) -> (serde_json::Value, serde_json::Value) {
    let buffer = SharedBuffer::default();
    let subscriber = LogSubscriber::new(LogFormat::Json, Level::INFO, buffer.clone());
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!(
            workflow_run_id = step.run_field(),
            step_seq = step.seq_field(),
            "an attempt ended"
        );
    });
    let line: serde_json::Value = serde_json::from_str(buffer.text().trim()).expect("a JSON line");
    (line["workflow_run_id"].clone(), line["step_seq"].clone())
}

#[test]
fn the_record_of_a_step_holds_the_run_id_of_the_api_and_the_position() {
    let step = LoggedStep::of_columns(Some(RUN), Some(4));

    let (run, seq) = fields_in_the_line(step);

    let run_text = WorkflowRunIdText(RUN).to_text().expect("a text form");
    assert_eq!((run, seq), (run_text.into(), 4.into()));
}

/// The task run of an end hook names the run that started it and no step
/// position; a plain task run names neither.
#[test]
fn a_task_run_that_is_no_step_leaves_both_fields_out() {
    for (run, seq) in [(None, None), (Some(RUN), None), (None, Some(4))] {
        let step = LoggedStep::of_columns(run, seq);
        assert_eq!(step, LoggedStep::NotAStep, "{run:?} {seq:?}");
    }
    assert_eq!(
        fields_in_the_line(LoggedStep::NotAStep),
        (serde_json::Value::Null, serde_json::Value::Null)
    );
}

/// A claim row names the workflow run and holds no step position.
#[test]
fn the_record_of_a_claim_names_the_run_and_leaves_the_position_out() {
    let (run, seq) = fields_in_the_line(LoggedStep::of_claim(Some(RUN)));

    let run_text = WorkflowRunIdText(RUN).to_text().expect("a text form");
    assert_eq!((run, seq), (run_text.into(), serde_json::Value::Null));
    assert_eq!(LoggedStep::of_claim(None), LoggedStep::NotAStep);
}

/// The step is the node of the run that owns it, not of the root run of
/// its tree.
#[test]
fn the_step_of_a_run_frame_is_its_workflow_node() {
    let frame = RunWorkflow::InWorkflow {
        workflow_id: RUN,
        step_seq: StepNumber::try_from(4).expect("a step number"),
        root_workflow_id: ROOT,
    };

    assert_eq!(
        LoggedStep::from(frame),
        LoggedStep::of_columns(Some(RUN), Some(4))
    );
    assert_eq!(
        LoggedStep::from(RunWorkflow::NotInWorkflow),
        LoggedStep::NotAStep
    );
}
