//! The stop policy of a task against its stored cancel grace.

use perennial_core_model::core::task::execution::{ExecutionMode, OnStopRequest};

#[test]
fn isolated_on_stop_request_maps_between_policy_and_stored_grace() {
    use crate::worker::executor::slots::IsolatedCancelStop;
    use perennial_core_model::core::frame_bounds::CancelGraceMicros;
    use perennial_core_model::core::task::TaskOptions;

    assert_eq!(
        OnStopRequest::KillAfterGrace.isolated_cancel_grace_micros(500),
        Some(500)
    );
    assert_eq!(
        OnStopRequest::LeaveToBody.isolated_cancel_grace_micros(500),
        None
    );

    let base = |execution, cancel_grace_micros| TaskOptions {
        task_name: "t".to_owned(),
        queue: None,
        good_until: None,
        retry_for: None,
        retry_policy: None,
        timeout_micros: None,
        execution,
        cancel_grace_micros,
        output_limit: perennial_core_model::core::task::TaskOutputLimit::NotDeclared,
    };
    assert_eq!(
        base(ExecutionMode::Isolated, None).isolated_on_stop_request(),
        Some(OnStopRequest::LeaveToBody)
    );
    assert_eq!(
        base(ExecutionMode::Isolated, Some(250)).isolated_on_stop_request(),
        Some(OnStopRequest::KillAfterGrace)
    );
    assert_eq!(
        base(ExecutionMode::SharedAsync, Some(1_000)).isolated_on_stop_request(),
        None
    );
    assert_eq!(
        IsolatedCancelStop::CooperativeOnly.on_stop_request(),
        OnStopRequest::LeaveToBody
    );
    assert_eq!(
        IsolatedCancelStop::KillAfterGrace(CancelGraceMicros::new(500_000).expect("grace"))
            .on_stop_request(),
        OnStopRequest::KillAfterGrace
    );
}
