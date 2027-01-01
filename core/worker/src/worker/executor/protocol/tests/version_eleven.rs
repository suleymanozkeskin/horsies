//! Protocol v11 wire tests: optional `database` on `init` (zero child DB pool
//! for plain task children), begun-attempt hand-off fields (`worker_id: i32`,
//! `claim_generation: i64`, `begun_at`, `retention_class_id`, `origin`),
//! expanded `CancelRunCause`, and strict rejection of v10 init frames and
//! invalid origin / fence bounds.

use serde_json::json;

use super::*;
use crate::worker::executor::supervisor::exit::{ChildExit, LossReading, ReapedExit};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::lifecycle::ExitFacts;

#[test]
fn init_frame_round_trips_with_database_none_for_plain_task_child() {
    let init = ParentFrame::Init(InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-plain-child".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: ChildKind::Isolated(IsolatedChild {
            pool: ChildPool {
                min_size: PoolMinSize::new(0).unwrap(),
                max_size: PoolMaxSize::new(1).unwrap(),
                check: false,
            },
        }),
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    });
    let encoded = encode_parent_frame(&init).unwrap().to_bytes();
    assert_eq!(decode_parent_bytes(&encoded), Ok(init));
}

#[test]
fn begun_run_and_shared_run_frames_round_trip_with_fence_fields() {
    let begun = whole_second_claim_time();
    let run = ParentFrame::Run {
        run: RunFrame {
            task_id: task_id(T5),
            task_name: "app.tasks.work".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
            worker_id: 7,
            claim_generation: 42_000,
            begun_at: begun,
            retention_class_id: 3,
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: 4,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            trace: perennial_core_model::events::RunTrace::NoCarrier,
            input: TaskInputText::new(r#"{"x":1}"#.to_owned()),
        },
        run_lease: RunLease::Until {
            remaining_micros: RunLeaseMicros::new(15_000_000).unwrap(),
        },
    };
    let encoded_run = encode_parent_frame(&run).unwrap().to_bytes();
    assert_eq!(decode_parent_bytes(&encoded_run), Ok(run));

    let shared = ParentFrame::SharedRun {
        run: SharedRunFrame {
            dispatch: DispatchNumber::new(9).unwrap(),
            task_id: task_id(T4),
            task_name: "app.tasks.shared".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
            worker_id: 8,
            claim_generation: 42_001,
            begun_at: begun,
            retention_class_id: 2,
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: 1,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work: SharedWork::AsyncTask {
                timeout_micros: TaskTimeoutMicros::new(5_000_000).unwrap(),
                cancel_grace_micros: CancelGraceMicros::new(2_000_000).unwrap(),
            },
            trace: perennial_core_model::events::RunTrace::NoCarrier,
            input: TaskInputText::new(r#"{"y":2}"#.to_owned()),
        },
        run_lease: RunLease::NotEnforced,
    };
    let encoded_shared = encode_parent_frame(&shared).unwrap().to_bytes();
    assert_eq!(decode_parent_bytes(&encoded_shared), Ok(shared));
}

#[test]
fn cancel_run_of_an_isolated_run_round_trips_each_cause() {
    for cause in [
        CancelRunCause::Operator,
        CancelRunCause::WorkflowEnding,
        CancelRunCause::WorkflowStopSteps,
        CancelRunCause::RunCancel,
        CancelRunCause::ClaimLost,
        CancelRunCause::WakeUpTimeLimit,
        CancelRunCause::WorkerDraining,
        CancelRunCause::Timeout,
    ] {
        let frame = ParentFrame::CancelRun {
            target: CancelTarget::Isolated {
                task_id: task_id(T1),
            },
            cause,
        };
        let encoded = encode_parent_frame(&frame).unwrap().to_bytes();
        assert_eq!(decode_parent_bytes(&encoded), Ok(frame));
    }
}

#[test]
fn v10_init_is_protocol_mismatch_and_invalid_origin_or_generation_is_rejected() {
    let v10_init = framed(
        r#"{"kind":"init","protocol":10,"program":{"kind":"host"},"log_level":"info","database":null,"process_name":"c","child_kind":{"kind":"handler"}}"#,
        b"",
    );
    assert_eq!(
        decode_parent_bytes(&v10_init),
        Err(ParentFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(10),
        })),
    );

    let bad_origin = json!({
        "kind": "run",
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": 1,
        "claim_generation": 1,
        "begun_at": "2026-11-16T09:30:00Z",
        "retention_class_id": 1,
        "tree_root": "00000000-0000-0000-0000-000000007007",
        "operation_chain_root": "00000000-0000-0000-0000-000000007007",
        "origin": 9,
        "work": {"kind": "run", "cancel_grace_micros": 1000000},
        "trace": {"kind": "no_carrier"},
        "run_lease": {"kind": "not_enforced"},
    });
    assert_eq!(
        malformed_parent(&framed(&bad_origin.to_string(), b"{}")),
        MalformedFrame::OutOfBounds {
            field: "origin".to_owned(),
        }
    );

    let zero_gen = json!({
        "kind": "run",
        "task_id": T1,
        "task_name": "t",
        "queue_name": "default",
        "attempt": 1,
        "max_retries": 0,
        "worker_id": 1,
        "claim_generation": 0,
        "begun_at": "2026-11-16T09:30:00Z",
        "retention_class_id": 1,
        "tree_root": "00000000-0000-0000-0000-000000007007",
        "operation_chain_root": "00000000-0000-0000-0000-000000007007",
        "origin": 1,
        "workflow": {"kind": "not_in_workflow"},
        "lineage": {"rerun_epoch": null, "origin": {"kind": "sent_by_caller"}, "root_origin": {"kind": "sent_by_caller"}},
        "work": {"kind": "run", "cancel_grace_micros": 1000000},
        "trace": {"kind": "no_carrier"},
        "run_lease": {"kind": "not_enforced"},
    });
    assert_eq!(
        malformed_parent(&framed(&zero_gen.to_string(), b"{}")),
        MalformedFrame::OutOfBounds {
            field: "claim_generation".to_owned(),
        }
    );
}

#[test]
fn child_exit_maps_to_exit_facts_and_detects_parent_gone_and_lease_end() {
    assert_eq!(
        ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)).to_exit_facts(),
        ExitFacts {
            kind: ChildProcessExitKind::OsSignal,
            value: Some(libc::SIGKILL),
        }
    );
    assert_eq!(
        ChildExit::Reaped(ReapedExit::ExitedWith(CORE_STOPPED_EXIT_CODE)).to_exit_facts(),
        ExitFacts {
            kind: ChildProcessExitKind::CoreStopped,
            value: Some(CORE_STOPPED_EXIT_CODE),
        }
    );
    let lease_exit = ChildExit::Reaped(ReapedExit::ExitedWith(RUN_LEASE_ENDED_EXIT_CODE));
    assert_eq!(lease_exit.loss_reading(), LossReading::SeatLeaseExpired);
    assert!(!lease_exit.is_live_parent_gone_defect());
    assert_eq!(
        lease_exit.to_exit_facts(),
        ExitFacts {
            kind: ChildProcessExitKind::ExitCode,
            value: Some(RUN_LEASE_ENDED_EXIT_CODE),
        }
    );
    assert!(
        ChildExit::Reaped(ReapedExit::ExitedWith(PARENT_GONE_EXIT_CODE))
            .is_live_parent_gone_defect()
    );
    assert_eq!(
        ChildExit::ExitUnknown.to_exit_facts(),
        ExitFacts {
            kind: ChildProcessExitKind::NotSeen,
            value: None,
        }
    );
}
