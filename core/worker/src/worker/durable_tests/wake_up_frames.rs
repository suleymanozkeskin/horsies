//! Tests of `host::running_body::wake_up_host::tests` that use the layer worker.

use crate::worker::executor::protocol::{
    decode_child_frame, decode_parent_frame, encode_child_frame, encode_parent_frame, ChildFrame,
    ParentFrame, RunLease, WakeUpCodeMissingFrame, WakeUpEndNotWrittenFrame, WakeUpFrame,
    HEADER_BYTES,
};
use chrono::Utc;
use perennial_core_durable::host::running_body::wake_up_report::{
    ChildAfterFrame, WakeUpCancelCause, WakeUpEndedFrame, WakeUpPhase, WakeUpStuckFrame,
};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::frame_bounds::RunLeaseMicros;
use perennial_core_model::core::frame_values::FailureDetail;
use perennial_core_model::core::reported_work::{
    DispatchNumber, LeftoverName, RssReading, StuckWork,
};
use perennial_core_model::events::RunTrace;
use std::future::Future;
use uuid::Uuid;

/// A wake-up frame with a value in each field that can have one.
fn wake_up_frame() -> WakeUpFrame {
    WakeUpFrame {
        workflow_run_id: Uuid::new_v4(),
        retention_class_id: 2,
        workflow_version_id: 11,
        pending_version_id: Some(12),
        workflow_name: "app.flows.durable".to_owned(),
        workflow_version: 2,
        form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
        max_steps_per_segment: Some(
            perennial_core_model::core::declarations::TEST_DURABLE_SEGMENT_STEPS,
        ),
        run_state: perennial_core_model::catalog::WorkflowRunState::Active,
        wake_up_placement: 1,
        wake_up_crash_count: 0,
        wake_up_suspect_count: 1,
        deadline: Some(Utc::now()),
        end_window_ends_at: None,
        had_older_running_defect: false,
        worker_id: 5,
        claim_generation: 99,
        began_at: Utc::now(),
        wake_up_time_limit_micros: 60_000_000,
        wake_up_time_slice_micros: 10_000_000,
        wake_up_linger_micros: 2_000_000,
        cancel_grace_micros: 5_000_000,
        wake_up_crash_limit: 3,
        trace: RunTrace::NoCarrier,
        run_trace_id: Uuid::new_v4(),
        run_span_id: 11,
        wake_up_span_id: 12,
    }
}

/// Each frame that the parent sends about the wake-up `wu`.
fn parent_frames_of(wu: &WakeUpFrame) -> Vec<ParentFrame> {
    let lease = RunLease::Until {
        remaining_micros: RunLeaseMicros::new(30_000_000).unwrap(),
    };

    vec![
        ParentFrame::RunWakeUp {
            wake_up: wu.clone(),
            run_lease: lease,
        },
        ParentFrame::SharedRunWakeUp {
            dispatch: DispatchNumber::new(4).unwrap(),
            wake_up: wu.clone(),
            run_lease: RunLease::NotEnforced,
        },
        ParentFrame::WakeUpLingerWake {
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
        },
        ParentFrame::SuspendLingerNow {
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
        },
        ParentFrame::CancelWakeUp {
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
            cause: WakeUpCancelCause::WorkerStop,
        },
    ]
}

/// Each frame that the child sends about the wake-up `wu`.
fn child_frames_of(wu: &WakeUpFrame) -> Vec<ChildFrame> {
    vec![
        ChildFrame::WakeUpEnded(WakeUpEndedFrame {
            dispatch: Some(DispatchNumber::new(4).unwrap()),
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
            ended_how: SeatEndCode::TimeLimitOnSharedSeat.to_db_code(),
            steps_recorded: 3,
            phase_at_end: WakeUpPhase::ReplayOrUserCode,
            body_dropped_before_commit: true,
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        }),
        ChildFrame::WakeUpEndNotWritten(WakeUpEndNotWrittenFrame {
            dispatch: None,
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
            ended_how: SeatEndCode::TimeLimitInDatabaseCall.to_db_code(),
            steps_recorded: 2,
            detail: FailureDetail::cut("the commit of the release failed: connection lost"),
        }),
        ChildFrame::WakeUpCodeMissing(WakeUpCodeMissingFrame {
            dispatch: Some(DispatchNumber::new(4).unwrap()),
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
        }),
        ChildFrame::WakeUpStuck(WakeUpStuckFrame {
            dispatch: None,
            workflow_run_id: wu.workflow_run_id,
            claim_generation: wu.claim_generation,
            phase: WakeUpPhase::InlineStep,
            work: StuckWork::new(1, 0, vec![LeftoverName::cut("wake_up_body")]).unwrap(),
        }),
    ]
}

#[test]
fn protocol_wake_up_frames_round_trip_cleanly() {
    let wu = wake_up_frame();
    for frame in parent_frames_of(&wu) {
        let encoded = encode_parent_frame(&frame).expect("encode parent wake-up frame");
        let meta = &encoded.head()[HEADER_BYTES..];
        let mut body = Vec::with_capacity(encoded.body_len());
        for slice in encoded.body_slices() {
            body.extend_from_slice(slice);
        }
        let decoded = decode_parent_frame(meta, body).expect("decode parent wake-up frame");
        assert_eq!(decoded, frame);
    }

    for frame in child_frames_of(&wu) {
        let encoded = encode_child_frame(&frame).expect("encode child wake-up frame");
        let meta = &encoded.head()[HEADER_BYTES..];
        let mut body = Vec::with_capacity(encoded.body_len());
        for slice in encoded.body_slices() {
            body.extend_from_slice(slice);
        }
        let decoded = decode_child_frame(meta, body).expect("decode child wake-up frame");
        assert_eq!(decoded, frame);
    }
}
