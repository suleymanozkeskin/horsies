//! The refusals of the pure preparation of a task rerun that no other test
//! covers: a command id that is no client UUIDv7, a source with no decoded
//! input and no override, and a priority outside its range.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::core::history::rerun::tests::{sample_end, sample_run};
use crate::core::task::TaskRunOrigin;

fn ended_source(decoded_input: Option<DecodedValue>) -> RerunSourceSnapshot {
    let run = sample_run(TaskRunOrigin::Send, None);
    let end = sample_end(&run, RunEndKind::Failed);
    RerunSourceSnapshot::Ended {
        run: Box::new(run),
        end: Box::new(end),
        decoded_input,
    }
}

fn request_for(source: &RerunSourceSnapshot) -> TaskRerunRequest {
    match source {
        RerunSourceSnapshot::Ended { run, .. } => {
            TaskRerunRequest::new(run.task_run_id, 1, "rerun under test")
        }
        RerunSourceSnapshot::Live { .. } | RerunSourceSnapshot::Absent { .. } => {
            panic!("the tests build ended sources only")
        }
    }
}

/// A command id that is no client UUIDv7 is refused before the source is
/// read for eligibility.
#[test]
fn a_command_id_that_is_no_client_uuid7_is_refused() {
    let source = ended_source(Some(DecodedValue::Decoded(b"{}".to_vec())));
    let mut request = request_for(&source);
    request.command_id = Some(Uuid::nil());

    let refused = prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default());

    match refused {
        Err(TaskRerunError::InvalidCommandId { command_id }) => {
            assert_eq!(command_id, Uuid::nil());
        }
        other => panic!("expected InvalidCommandId, got {other:?}"),
    }
}

/// A source that was read with no input override must carry its decoded
/// input: a snapshot without it is a corrupt command record, not a rerun of
/// an empty input.
#[test]
fn a_source_with_no_decoded_input_and_no_override_is_a_corrupt_command_record() {
    let source = ended_source(None);
    let request = request_for(&source);

    let refused = prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default());

    match refused {
        Err(TaskRerunError::CorruptCommandRecord { reason }) => {
            assert!(reason.contains("input_override"), "{reason}");
        }
        other => panic!("expected CorruptCommandRecord, got {other:?}"),
    }
}

/// A priority outside `1..=100` is refused with the value it carried.
#[test]
fn a_priority_outside_its_range_is_refused() {
    for priority in [0_i16, 101] {
        let source = ended_source(Some(DecodedValue::Decoded(b"{}".to_vec())));
        let mut request = request_for(&source);
        request.priority = Some(priority);

        let refused =
            prepare_task_rerun_from_source(&request, source, &PrepareSendConfig::default());

        match refused {
            Err(TaskRerunError::Validation(SendValidationError::PriorityOutOfRange {
                priority: refused_priority,
            })) => assert_eq!(refused_priority, priority),
            other => panic!("{priority}: expected PriorityOutOfRange, got {other:?}"),
        }
    }
}
