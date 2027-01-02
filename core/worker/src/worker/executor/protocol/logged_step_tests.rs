//! The step that a run frame names in the log.

use crate::worker::executor::protocol::run_workflow::RunWorkflow;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::events::feed_values::StepNumber;
use uuid::Uuid;

const RUN: Uuid = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0007);

const ROOT: Uuid = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0009);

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
