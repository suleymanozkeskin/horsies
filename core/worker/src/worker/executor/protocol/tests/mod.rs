//! Tests of the frame codec: byte examples of the Python codec, pinned
//! version-5 metadata, every refusal, and the read buffer.

mod field_checks;
mod frame_steps;
mod held_blocks;
mod metadata_reads;
mod parent_field_checks;
mod python_vectors;
mod version_eight;
mod version_eighteen;
mod version_eleven;
mod version_fifteen;
mod version_five;
mod version_four;
mod version_fourteen;
mod version_nine;
mod version_seven;
mod version_seventeen;
mod version_six;
mod version_sixteen;
mod version_ten;
mod version_thirteen;
mod version_three;
mod version_twelve;
mod version_twenty;
mod version_twenty_five;
mod version_twenty_seven;
mod version_twenty_six;
mod version_twenty_three;
mod version_twenty_two;

use std::num::NonZeroU64;

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use self::python_vectors::*;
use super::*;
use perennial_core_model::core::codec::StrictJsonError;
use perennial_core_model::core::config::socket::{
    KeepaliveProbes, KeepaliveSeconds, TcpKeepalivesConfig, TcpUserTimeoutConfig,
    TcpUserTimeoutMicros,
};
use perennial_core_model::core::config::{PostgresConfig, PostgresConfigError};
use perennial_core_model::core::task::error::OutcomeCode;
use perennial_core_model::events::{AttemptNumber, QueueName};
use perennial_core_store::broker::core_rows::StatementLog;

const T1: &str = "0190f5a2-7b1c-7d3e-8f00-000000000001";
const T2: &str = "0190f5a2-7b1c-7d3e-8f00-000000000002";
const T3: &str = "0190f5a2-7b1c-7d3e-8f00-000000000003";
const T4: &str = "0190f5a2-7b1c-7d3e-8f00-000000000004";
const T5: &str = "0190f5a2-7b1c-7d3e-8f00-000000000005";

fn task_id(text: &str) -> Uuid {
    Uuid::parse_str(text).unwrap()
}

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

/// A frame from its metadata text and body; the header names both lengths.
fn framed(meta: &str, body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u32::try_from(meta.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(&u64::try_from(body.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(meta.as_bytes());
    bytes.extend_from_slice(body);
    bytes
}

/// A frame whose metadata text holds the slot `<this version>` where the
/// protocol version of this build goes, so no test pins the number.
fn framed_at_this_version(meta: &str, body: &[u8]) -> Vec<u8> {
    framed(
        &meta.replace("<this version>", &PROTOCOL_VERSION.to_string()),
        body,
    )
}

/// The metadata and the body of one whole frame, cut by its header.
fn split(bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut header = [0_u8; HEADER_BYTES];
    header.copy_from_slice(&bytes[..HEADER_BYTES]);
    let sizes = parse_header(header).unwrap();
    let body_at = HEADER_BYTES + sizes.meta_bytes();
    assert_eq!(bytes.len(), body_at + sizes.body_bytes());
    (
        bytes[HEADER_BYTES..body_at].to_vec(),
        bytes[body_at..].to_vec(),
    )
}

fn decode_child_bytes(bytes: &[u8]) -> Result<ChildFrame, ChildFrameRefusal> {
    let (meta, body) = split(bytes);
    decode_child_frame(&meta, body)
}

fn decode_parent_bytes(bytes: &[u8]) -> Result<ParentFrame, ParentFrameRefusal> {
    let (meta, body) = split(bytes);
    decode_parent_frame(&meta, body)
}

/// A frame that waited before its write carries the run lease that is left then,
/// and 0 when the lease ended in the wait: the child never counts a longer lease
/// than its worker has. `frame_with` makes the frame `kind` with a lease.
fn assert_the_wait_is_taken_from_the_lease(
    kind: &str,
    frame_with: impl Fn(RunLease) -> ParentFrame,
) {
    let lease = |micros| RunLease::Until {
        remaining_micros: RunLeaseMicros::new(micros).unwrap(),
    };
    let waited = std::time::Duration::from_millis(1_500);
    for (given, left) in [
        (lease(25_000_000), lease(23_500_000)),
        (lease(1_000_000), lease(0)),
        (RunLease::NotEnforced, RunLease::NotEnforced),
    ] {
        let bytes = encode_waited_parent_frame(&frame_with(given), waited)
            .unwrap()
            .to_bytes();
        assert_eq!(
            decode_parent_bytes(&bytes),
            Ok(frame_with(left)),
            "{kind}: {given:?}"
        );
    }
}

/// Encode, check the bytes, decode, check the frame.
fn assert_child_bytes(frame: &ChildFrame, expected: &[u8]) {
    let bytes = encode_child_frame(frame).unwrap().to_bytes();
    assert_eq!(
        String::from_utf8_lossy(&bytes),
        String::from_utf8_lossy(expected)
    );
    assert_eq!(bytes, expected);
    assert_eq!(&decode_child_bytes(expected).unwrap(), frame);
}

fn assert_parent_bytes(frame: &ParentFrame, expected: &[u8]) {
    let bytes = encode_parent_frame(frame).unwrap().to_bytes();
    assert_eq!(
        String::from_utf8_lossy(&bytes),
        String::from_utf8_lossy(expected)
    );
    assert_eq!(bytes, expected);
    assert_eq!(&decode_parent_bytes(expected).unwrap(), frame);
}

fn assert_preload_bytes(frame: &PreloadFrame, expected: &[u8]) {
    let bytes = encode_preload_frame(frame).unwrap().to_bytes();
    assert_eq!(bytes, expected);
    let (meta, body) = split(expected);
    assert_eq!(&decode_preload_frame(&meta, &body).unwrap(), frame);
}

fn malformed_child(bytes: &[u8]) -> MalformedFrame {
    match decode_child_bytes(bytes) {
        Err(ChildFrameRefusal::Malformed(malformed)) => malformed,
        other => panic!("expected a malformed frame, got {other:?}"),
    }
}

fn malformed_parent(bytes: &[u8]) -> MalformedFrame {
    match decode_parent_bytes(bytes) {
        Err(ParentFrameRefusal::Malformed(malformed)) => malformed,
        other => panic!("expected a malformed frame, got {other:?}"),
    }
}

fn run_ref(dispatch: u64, task: &str) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(dispatch).unwrap(),
        task_id: task_id(task),
    }
}

fn rss(value: f64) -> RssReading {
    RssReading::Mb(RssMb::new(value).unwrap())
}

fn names(texts: &[&str]) -> Vec<LeftoverName> {
    texts
        .iter()
        .map(|text| LeftoverName::new((*text).to_owned()).unwrap())
        .collect()
}

fn claim_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0).unwrap() + chrono::Duration::microseconds(123_456)
}

fn whole_second_claim_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0).unwrap()
}

/// The queue of the run frames of these tests.
fn default_queue() -> QueueName {
    QueueName::new("default".to_owned()).unwrap()
}

fn pool() -> ChildPool {
    ChildPool {
        min_size: PoolMinSize::new(0).unwrap(),
        max_size: PoolMaxSize::new(1).unwrap(),
        check: true,
    }
}

fn isolated_kind() -> ChildKind {
    ChildKind::Isolated(IsolatedChild { pool: pool() })
}

/// The value whose JSON text is `text`: the body of its frame is the byte 0
/// and the text.
fn value(text: &str) -> ReportedResult {
    ReportedResult::value(text.as_bytes())
}

/// The start time of the attempts of these tests.
fn start_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 1).unwrap() + chrono::Duration::microseconds(250_000)
}

/// A start that the child reported, at [`start_time`].
fn reported() -> perennial_core_model::events::AttemptStart {
    perennial_core_model::events::AttemptStart::Reported {
        started_at: start_time(),
    }
}

/// The wire text of [`reported`].
const REPORTED: &str = r#"{"kind":"reported","time":"2026-11-16T09:30:01.250Z"}"#;

// ---------------------------------------------------------------------------
// Byte examples of the Python codec: frames whose content did not change
// ---------------------------------------------------------------------------

#[test]
fn the_stop_frame_has_the_python_bytes() {
    assert_parent_bytes(&ParentFrame::Stop, &hex(PY_STOP));
}

#[test]
fn boot_failed_frames_have_the_python_bytes() {
    assert_child_bytes(
        &ChildFrame::BootFailed(BootFailedFrame {
            cause: ReportedBootCause::ResourceShortage(ShortageErrno::Emfile),
            error_name: BootErrorName::new("OSError".to_owned()).unwrap(),
            detail: BootDetail::new("[Errno 24] Too many open files".to_owned()).unwrap(),
        }),
        &hex(PY_BOOT_FAILED_SHORTAGE),
    );
    assert_child_bytes(
        &ChildFrame::BootFailed(BootFailedFrame {
            cause: ReportedBootCause::AppLoadFailed,
            error_name: BootErrorName::new("ImportError".to_owned()).unwrap(),
            detail: BootDetail::new("no module named app".to_owned()).unwrap(),
        }),
        &hex(PY_BOOT_FAILED_APP_LOAD),
    );
}

#[test]
fn left_work_reports_have_the_python_bytes() {
    assert_child_bytes(
        &ChildFrame::LeftWorkEnded(LeftWorkEndedFrame {
            task_id: task_id(T1),
            end: LeftWorkEnd::Cancelled,
            rss: rss(41.5),
        }),
        &hex(PY_LEFT_WORK_ENDED),
    );
    assert_child_bytes(
        &ChildFrame::LeftWorkEnded(LeftWorkEndedFrame {
            task_id: task_id(T1),
            end: LeftWorkEnd::InGrace,
            rss: RssReading::Unreadable,
        }),
        &hex(PY_LEFT_WORK_ENDED_RSS_UNREADABLE),
    );
    let job_names: Vec<String> = (0..10).map(|at| format!("job_{at}")).collect();
    let job_names: Vec<&str> = job_names.iter().map(String::as_str).collect();
    assert_child_bytes(
        &ChildFrame::LeftWorkStuck(LeftWorkStuckFrame {
            task_id: task_id(T1),
            still: LoopHoldsTasks::new(NonZeroU64::new(12).unwrap(), names(&job_names)).unwrap(),
        }),
        &hex(PY_LEFT_WORK_STUCK),
    );
}

#[test]
fn run_reports_have_the_python_bytes() {
    assert_child_bytes(
        &ChildFrame::DeadlineFired(run_ref(7, T2)),
        &hex(PY_DEADLINE_FIRED),
    );
    assert_child_bytes(
        &ChildFrame::SecondCancel(run_ref(7, T2)),
        &hex(PY_SECOND_CANCEL),
    );
    assert_child_bytes(
        &ChildFrame::RunStuck(RunStuckFrame {
            run: run_ref(3, T3),
            work: StuckWork::new(2, 1, names(&["main", "helper"])).unwrap(),
        }),
        &hex(PY_RUN_STUCK),
    );
}

#[test]
fn loop_blocked_frames_have_the_python_bytes() {
    assert_child_bytes(
        &ChildFrame::LoopBlocked(LoopBlockedFrame {
            culprit: LoopCulprit::Run(run_ref(4, T4)),
            blocked_micros: 5012000,
            location: BlockedWhere::new("app.py:12 in spin".to_owned()).unwrap(),
        }),
        &framed(
            r#"{"kind":"loop_blocked","culprit":{"kind":"run","dispatch":4,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000004"},"blocked_micros":5012000,"where":"app.py:12 in spin"}"#,
            b"",
        ),
    );
    assert_child_bytes(
        &ChildFrame::LoopBlocked(LoopBlockedFrame {
            culprit: LoopCulprit::Unknown,
            blocked_micros: 0,
            location: BlockedWhere::new(String::new()).unwrap(),
        }),
        &framed(
            r#"{"kind":"loop_blocked","culprit":{"kind":"unknown"},"blocked_micros":0,"where":""}"#,
            b"",
        ),
    );
}

#[test]
fn a_loop_blocked_frame_names_the_wake_up_that_held_the_loop() {
    let frame = ChildFrame::LoopBlocked(LoopBlockedFrame {
        culprit: LoopCulprit::WakeUp {
            dispatch: DispatchNumber::new(6).unwrap(),
            workflow_run_id: task_id(T4),
        },
        blocked_micros: 5012000,
        location: BlockedWhere::new("wake-up body".to_owned()).unwrap(),
    });
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains("\"kind\":\"wake_up\""), "{text}");
    assert_eq!(decode_child_bytes(&bytes).unwrap(), frame);
}

/// Non-ASCII text stays UTF-8, and quotes and line feeds are escaped as
/// Python's `json.dumps(ensure_ascii=False)` escapes them.
#[test]
fn text_is_escaped_as_python_escapes_it() {
    assert_child_bytes(
        &ChildFrame::LoopBlocked(LoopBlockedFrame {
            culprit: LoopCulprit::Unknown,
            blocked_micros: 1000,
            location: BlockedWhere::new("\u{e4}\u{f6} \"q\"\n".to_owned()).unwrap(),
        }),
        &framed(
            r#"{"kind":"loop_blocked","culprit":{"kind":"unknown"},"blocked_micros":1000,"where":"äö \"q\"\n"}"#,
            b"",
        ),
    );
}

#[test]
fn preload_frames_have_the_python_bytes() {
    assert_preload_bytes(
        &PreloadFrame::PreloadReady {
            pid: ProcessId::new(4242).unwrap(),
        },
        &hex(PY_PRELOAD_READY),
    );
    assert_preload_bytes(
        &PreloadFrame::ChildForked {
            pid: ProcessId::new(4243).unwrap(),
        },
        &hex(PY_CHILD_FORKED),
    );
    assert_preload_bytes(
        &PreloadFrame::ForkFailed {
            reason: PreloadReason::new("fork: EAGAIN".to_owned()).unwrap(),
        },
        &hex(PY_FORK_FAILED),
    );
    assert_preload_bytes(
        &PreloadFrame::PreloadRefused {
            reason: PreloadReason::new("threads running: 2".to_owned()).unwrap(),
        },
        &hex(PY_PRELOAD_REFUSED),
    );
}

// ---------------------------------------------------------------------------
// Version check
// ---------------------------------------------------------------------------

#[test]
fn a_version_one_ready_frame_is_a_protocol_mismatch() {
    assert_eq!(
        decode_child_bytes(&hex(PY_V1_READY)),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::NotNamed,
        })),
    );
}

#[test]
fn a_version_one_init_frame_is_a_protocol_mismatch() {
    assert_eq!(
        decode_parent_bytes(&hex(PY_V1_INIT)),
        Err(ParentFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::NotNamed,
        })),
    );
}

/// The version is read before any other field, so a later version with
/// fields this build does not know is still named as a mismatch.
#[test]
fn another_version_is_named_before_the_fields_are_read() {
    let later_version = u64::from(PROTOCOL_VERSION) + 1;
    let init = framed(
        &format!(
            r#"{{"kind":"init","protocol":{later_version},"a_field_of_a_later_version":true}}"#,
        ),
        b"",
    );
    assert_eq!(
        decode_parent_bytes(&init),
        Err(ParentFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(later_version),
        })),
    );
    let ready = framed(r#"{"kind":"ready","protocol":1,"pid":5}"#, b"");
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(1),
        })),
    );
}

#[test]
fn a_protocol_that_is_not_a_whole_number_is_malformed() {
    for protocol in [r#""2""#, "-0", "2.0", "null"] {
        let ready = framed(
            &format!(r#"{{"kind":"ready","protocol":{protocol},"pid":5,"rss_mb":null}}"#),
            b"",
        );
        assert_eq!(
            malformed_child(&ready),
            MalformedFrame::WrongType {
                field: "protocol".to_owned(),
                expected: ExpectedType::WholeNumber,
            },
            "{protocol}",
        );
    }
}

// ---------------------------------------------------------------------------
// Version-3 content, pinned
// ---------------------------------------------------------------------------

#[test]
fn the_ready_frame_names_the_protocol() {
    assert_child_bytes(
        &ChildFrame::Ready(ReadyFrame {
            pid: ProcessId::new(4242).unwrap(),
            rss: rss(27.25),
        }),
        &framed_at_this_version(
            r#"{"kind":"ready","protocol":<this version>,"pid":4242,"rss_mb":27.25}"#,
            b"",
        ),
    );
}

#[test]
fn the_init_frame_of_a_host_child() {
    assert_parent_bytes(
        &ParentFrame::Init(InitFrame {
            program: ChildProgram::Host,
            log_level: ChildLogLevel::Info,
            database: Some(ChildDatabaseInit {
                database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
                connection: ChildConnection::default(),
            }),
            process_name: "perennial-child".to_owned(),
            start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
            stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
                1_048_576,
            )
            .expect("1 MiB is a stored value limit"),
            sends_and_starts:
                perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
            child_kind: isolated_kind(),
            notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
            ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        }),
        &framed_at_this_version(
            concat!(
                r#"{"kind":"init","protocol":<this version>,"program":{"kind":"host"},"log_level":"info","#,
                r#""database":{"database_url":"postgresql://u@h/db","#,
                r#""connection":{"tcp_keepalives":{"kind":"on","idle_seconds":30,"#,
                r#""interval_seconds":10,"probes":3},"tcp_user_timeout":{"kind":"after","#,
                r#""microseconds":30000000},"pool_idle_close":{"kind":"after","microseconds":600000000},"server_sessions":{"kind":"kept"},"statement_log":"off"}},"#,
                r#""process_name":"perennial-child","#,
                r#""child_kind":{"kind":"isolated","pool":{"min_size":0,"max_size":1,"#,
                r#""check":true}},"#,
                r#""start_hook":{"kind":"no_start_hook"},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{"kind":"no_spans"},"served_app":{"kind":"no_client"}}"#,
            ),
            b"",
        ),
    );
}

#[test]
fn the_init_frame_of_a_python_child() {
    assert_parent_bytes(
        &ParentFrame::Init(InitFrame {
            program: ChildProgram::Python(PythonProgram {
                app_locator: "app:app".to_owned(),
                imports: vec!["app.tasks".to_owned()],
                sys_path_roots: vec!["/srv".to_owned()],
                parent_sys_path: vec!["/srv".to_owned(), "/usr/lib".to_owned()],
                parent_argv: vec!["perennial".to_owned(), "worker".to_owned()],
            }),
            log_level: ChildLogLevel::Warning,
            database: Some(ChildDatabaseInit {
                database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
                connection: ChildConnection::default(),
            }),
            process_name: "perennial-child".to_owned(),
            start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
            stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
                1_048_576,
            )
            .expect("1 MiB is a stored value limit"),
            sends_and_starts:
                perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
            child_kind: ChildKind::SharedAsync(SharedAsyncChild {
                seats: AsyncSeats::new(100).unwrap(),
                pool: pool(),
                executor_threads: ExecutorThreads::new(32).unwrap(),
                max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(
                    15_000_000,
                )
                .expect("15 s is a drain time"),
                database_step_connections:
                    crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                        .expect("0 is a database step pool size"),
            }),
            notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
            ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        }),
        &framed_at_this_version(
            concat!(
                r#"{"kind":"init","protocol":<this version>,"program":{"kind":"python","#,
                r#""app_locator":"app:app","imports":["app.tasks"],"sys_path_roots":["/srv"],"#,
                r#""parent_sys_path":["/srv","/usr/lib"],"parent_argv":["perennial","worker"]},"#,
                r#""log_level":"warning","database":{"database_url":"postgresql://u@h/db","#,
                r#""connection":{"tcp_keepalives":{"kind":"on","idle_seconds":30,"#,
                r#""interval_seconds":10,"probes":3},"tcp_user_timeout":{"kind":"after","#,
                r#""microseconds":30000000},"pool_idle_close":{"kind":"after","microseconds":600000000},"server_sessions":{"kind":"kept"},"statement_log":"off"}},"#,
                r#""process_name":"perennial-child","child_kind":{"kind":"shared_async","#,
                r#""seats":100,"pool":{"min_size":0,"max_size":1,"check":true},"#,
                r#""executor_threads":32,"max_drain_time_micros":15000000,"#,
                r#""database_step_connections":0},"#,
                r#""start_hook":{"kind":"no_start_hook"},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{"kind":"no_spans"},"served_app":{"kind":"no_client"}}"#,
            ),
            b"",
        ),
    );
}

fn shared_thread_init(recycle_above: MemoryLimit) -> ParentFrame {
    ParentFrame::Init(InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: Some(ChildDatabaseInit {
            database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
            connection: ChildConnection::default(),
        }),
        process_name: "perennial-child".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: ChildKind::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(4).unwrap(),
            pool: pool(),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
            recycle_above,
        }),
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    })
}

/// The init frame of a shared thread child, with `recycle_above` as the
/// JSON text of its limit (and none when `None`).
fn shared_thread_init_bytes(recycle_above: Option<&str>) -> Vec<u8> {
    let limit = recycle_above
        .map(|text| format!(r#","recycle_above":{text}"#))
        .unwrap_or_default();
    framed_at_this_version(
        &format!(
            concat!(
                r#"{{"kind":"init","protocol":<this version>,"program":{{"kind":"host"}},"log_level":"info","#,
                r#""database":{{"database_url":"postgresql://u@h/db","#,
                r#""connection":{{"tcp_keepalives":{{"kind":"on","idle_seconds":30,"#,
                r#""interval_seconds":10,"probes":3}},"tcp_user_timeout":{{"kind":"after","#,
                r#""microseconds":30000000}},"pool_idle_close":{{"kind":"after","microseconds":600000000}},"server_sessions":{{"kind":"kept"}},"statement_log":"off"}}}},"#,
                r#""process_name":"perennial-child","child_kind":{{"kind":"shared_thread","#,
                r#""seats":4,"pool":{{"min_size":0,"max_size":1,"check":true}}"#,
                r#"{limit},"max_drain_time_micros":15000000,"#,
                r#""database_step_connections":0}},"#,
                r#""start_hook":{{"kind":"no_start_hook"}},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{{"kind":"no_spans"}},"served_app":{{"kind":"no_client"}}}}"#,
            ),
            limit = limit,
        ),
        b"",
    )
}

#[test]
fn the_init_frame_of_a_shared_thread_child_carries_its_memory_limit() {
    assert_parent_bytes(
        &shared_thread_init(MemoryLimit::AtBytes(
            NonZeroU64::new(1_610_612_736).unwrap(),
        )),
        &shared_thread_init_bytes(Some(r#"{"kind":"at_bytes","bytes":1610612736}"#)),
    );
}

#[test]
fn the_init_frame_of_a_shared_thread_child_without_a_limit_says_off() {
    assert_parent_bytes(
        &shared_thread_init(MemoryLimit::Off),
        &shared_thread_init_bytes(Some(r#"{"kind":"off"}"#)),
    );
}

#[test]
fn a_shared_thread_init_frame_without_its_memory_limit_is_refused() {
    assert_eq!(
        malformed_parent(&shared_thread_init_bytes(None)),
        MalformedFrame::MissingField {
            field: "child_kind.recycle_above".to_owned(),
        },
    );
}

#[test]
fn a_shared_thread_init_frame_with_a_zero_memory_limit_is_refused() {
    assert_eq!(
        malformed_parent(&shared_thread_init_bytes(Some(
            r#"{"kind":"at_bytes","bytes":0}"#
        ))),
        MalformedFrame::OutOfBounds {
            field: "child_kind.recycle_above.bytes".to_owned(),
        },
    );
}

/// Keepalives off, the system's TCP user timeout, PgBouncer transaction mode
/// with the session URL of the parent's config, and the statement log on.
fn transaction_mode_connection() -> ChildConnection {
    ChildConnection {
        tcp_keepalives: TcpKeepalivesConfig::Off,
        tcp_user_timeout: TcpUserTimeoutConfig::SystemDefault,
        pool_idle_close: perennial_core_model::manifest::PoolIdleClose::Never,
        server_sessions: ServerSessions::PgBouncerTransactionMode {
            session_database_url: DatabaseUrl::new("postgresql://u@direct/db".to_owned()),
        },
        statement_log: StatementLog::Info,
    }
}

fn init_with(connection: ChildConnection) -> InitFrame {
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: Some(ChildDatabaseInit {
            database_url: DatabaseUrl::new("postgresql://u@pooler/db".to_owned()),
            connection,
        }),
        process_name: "perennial-child".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: isolated_kind(),
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    }
}

#[test]
fn the_init_frame_carries_keepalives_off_and_transaction_mode() {
    assert_parent_bytes(
        &ParentFrame::Init(init_with(transaction_mode_connection())),
        &framed_at_this_version(
            concat!(
                r#"{"kind":"init","protocol":<this version>,"program":{"kind":"host"},"log_level":"info","#,
                r#""database":{"database_url":"postgresql://u@pooler/db","#,
                r#""connection":{"tcp_keepalives":{"kind":"off"},"#,
                r#""tcp_user_timeout":{"kind":"system_default"},"#,
                r#""pool_idle_close":{"kind":"never"},"server_sessions":{"kind":"pgbouncer_transaction_mode","#,
                r#""session_database_url":"postgresql://u@direct/db"},"statement_log":"info"}},"#,
                r#""process_name":"perennial-child","#,
                r#""child_kind":{"kind":"isolated","pool":{"min_size":0,"max_size":1,"#,
                r#""check":true}},"#,
                r#""start_hook":{"kind":"no_start_hook"},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{"kind":"no_spans"},"served_app":{"kind":"no_client"}}"#,
            ),
            b"",
        ),
    );
}

#[test]
fn the_init_frame_carries_keepalive_values_and_a_user_timeout() {
    let connection = ChildConnection {
        tcp_keepalives: TcpKeepalivesConfig::On {
            idle_seconds: KeepaliveSeconds::try_from(45_u32).unwrap(),
            interval_seconds: KeepaliveSeconds::try_from(7_u32).unwrap(),
            probes: KeepaliveProbes::try_from(5_u32).unwrap(),
        },
        tcp_user_timeout: TcpUserTimeoutConfig::After {
            microseconds: TcpUserTimeoutMicros::try_from(1_500_000_u64).unwrap(),
        },
        pool_idle_close: perennial_core_model::manifest::PoolIdleClose::after_micros(90_000_000),
        server_sessions: ServerSessions::Kept,
        statement_log: StatementLog::Off,
    };
    let bytes = encode_parent_frame(&ParentFrame::Init(init_with(connection.clone())))
        .unwrap()
        .to_bytes();
    let text = String::from_utf8_lossy(&bytes);
    assert!(
        text.contains(concat!(
            r#""connection":{"tcp_keepalives":{"kind":"on","idle_seconds":45,"#,
            r#""interval_seconds":7,"probes":5},"tcp_user_timeout":{"kind":"after","#,
            r#""microseconds":1500000},"pool_idle_close":{"kind":"after","microseconds":90000000},"server_sessions":{"kind":"kept"},"statement_log":"off"}"#,
        )),
        "{text}"
    );
    match decode_parent_bytes(&bytes) {
        Ok(ParentFrame::Init(init)) => assert_eq!(init.database.unwrap().connection, connection),
        other => panic!("expected the init frame, got {other:?}"),
    }
}

/// An init frame whose `database.connection` object is `connection`.
fn init_bytes_with_connection(connection: &str) -> Vec<u8> {
    framed_at_this_version(
        &format!(
            concat!(
                r#"{{"kind":"init","protocol":<this version>,"program":{{"kind":"host"}},"#,
                r#""log_level":"info","database":{{"database_url":"postgresql://u@h/db","#,
                r#""connection":{}}},"process_name":"c","#,
                r#""child_kind":{{"kind":"isolated","pool":{{"min_size":0,"max_size":1,"#,
                r#""check":true}}}},"#,
                r#""start_hook":{{"kind":"no_start_hook"}},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{{"kind":"no_spans"}},"served_app":{{"kind":"no_client"}}}}"#,
            ),
            connection
        ),
        b"",
    )
}

#[test]
fn a_keepalive_value_outside_its_bounds_is_refused() {
    for (key, connection) in [
        (
            "database.connection.tcp_keepalives.probes",
            r#"{"tcp_keepalives":{"kind":"on","idle_seconds":30,"interval_seconds":10,"probes":0},"tcp_user_timeout":{"kind":"system_default"},"pool_idle_close":{"kind":"never"},"server_sessions":{"kind":"kept"},"statement_log":"off"}"#,
        ),
        (
            "database.connection.tcp_keepalives.idle_seconds",
            r#"{"tcp_keepalives":{"kind":"on","idle_seconds":32768,"interval_seconds":10,"probes":3},"tcp_user_timeout":{"kind":"system_default"},"pool_idle_close":{"kind":"never"},"server_sessions":{"kind":"kept"},"statement_log":"off"}"#,
        ),
        (
            "database.connection.tcp_user_timeout.microseconds",
            r#"{"tcp_keepalives":{"kind":"off"},"tcp_user_timeout":{"kind":"after","microseconds":0},"pool_idle_close":{"kind":"never"},"server_sessions":{"kind":"kept"},"statement_log":"off"}"#,
        ),
        (
            "database.connection.tcp_user_timeout.microseconds",
            r#"{"tcp_keepalives":{"kind":"off"},"tcp_user_timeout":{"kind":"after","microseconds":2147483647001},"pool_idle_close":{"kind":"never"},"server_sessions":{"kind":"kept"},"statement_log":"off"}"#,
        ),
    ] {
        assert_eq!(
            malformed_parent(&init_bytes_with_connection(connection)),
            MalformedFrame::OutOfBounds {
                field: key.to_owned(),
            },
            "{connection}"
        );
    }
}

#[test]
fn an_init_frame_without_its_connection_settings_is_refused() {
    let init = framed_at_this_version(
        concat!(
            r#"{"kind":"init","protocol":<this version>,"program":{"kind":"host"},"log_level":"info","#,
            r#""database":{"database_url":"postgresql://u@h/db"},"process_name":"c","#,
            r#""child_kind":{"kind":"isolated","pool":{"min_size":0,"max_size":1,"#,
            r#""check":true}},"#,
            r#""start_hook":{"kind":"no_start_hook"},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{"kind":"no_spans"},"served_app":{"kind":"no_client"}}"#,
        ),
        b"",
    );
    assert_eq!(
        malformed_parent(&init),
        MalformedFrame::MissingField {
            field: "database.connection".to_owned(),
        },
    );
}

#[test]
fn transaction_mode_without_its_session_url_is_refused() {
    let connection = concat!(
        r#"{"tcp_keepalives":{"kind":"off"},"tcp_user_timeout":{"kind":"system_default"},"#,
        r#""pool_idle_close":{"kind":"never"},"server_sessions":{"kind":"pgbouncer_transaction_mode"},"statement_log":"off"}"#,
    );
    assert_eq!(
        malformed_parent(&init_bytes_with_connection(connection)),
        MalformedFrame::MissingField {
            field: "database.connection.server_sessions.session_database_url".to_owned(),
        },
    );
}

#[test]
fn the_connection_of_a_config_is_its_tcp_settings_its_server_sessions_and_its_statement_log() {
    assert_eq!(
        ChildConnection::of_config(&PostgresConfig::from_database_url("postgresql://u@h/db")),
        Ok(ChildConnection::default()),
    );
    let mut config =
        PostgresConfig::from_pgbouncer_urls("postgresql://u@pooler/db", "postgresql://u@direct/db");
    config.tcp_keepalives = perennial_core_model::core::config::TcpKeepalivesConfig::Off;
    config.tcp_user_timeout =
        perennial_core_model::core::config::TcpUserTimeoutConfig::SystemDefault;
    config.pool_idle_close = perennial_core_model::manifest::PoolIdleClose::Never;
    config.echo = true;
    assert_eq!(
        ChildConnection::of_config(&config),
        Ok(transaction_mode_connection()),
    );
}

#[test]
fn a_config_that_does_not_validate_has_no_child_connection() {
    let config =
        PostgresConfig::from_pgbouncer_urls("postgresql://u@pooler/db", "postgresql://u@pooler/db");
    assert_eq!(
        ChildConnection::of_config(&config),
        Err(PostgresConfigError::SessionUrlIsTransactionPoolUrl),
    );
}

#[test]
fn the_isolated_run_frame_carries_the_input_as_its_body() {
    assert_parent_bytes(
        &ParentFrame::Run {
            run: RunFrame {
                task_id: task_id(T5),
                task_name: "app.tasks.add".to_owned(),
                queue_name: default_queue(),
                attempt: AttemptNumber::SMALLEST,
                max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
                worker_id: 1,
                claim_generation: 7,
                begun_at: claim_time(),
                retention_class_id: 1,
                tree_root: uuid::Uuid::from_u128(0x7007),
                operation_chain_root: uuid::Uuid::from_u128(0x7008),
                lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
                origin: 1,
                workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
                work: IsolatedWork::Run {
                    cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                        perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                    )
                    .expect("default grace"),
                },
                trace: perennial_core_model::events::RunTrace::NoCarrier,
                input: TaskInputText::new(r#"{"a":1,"b":2}"#.to_owned()),
            },
            run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
        },
        &framed(
            concat!(
                r#"{"kind":"run","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""task_name":"app.tasks.add","queue_name":"default","attempt":1,"max_retries":0,"#,
                r#""worker_id":1,"claim_generation":7,"#,
                r#""begun_at":"2026-11-16T09:30:00.123456Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007008","origin":1,"workflow":{"kind":"not_in_workflow"},"lineage":{"rerun_epoch":null,"origin":{"kind":"sent_by_caller"},"root_origin":{"kind":"sent_by_caller"}},"#,
                r#""work":{"kind":"run","cancel_grace_micros":5000000},"#,
                r#""trace":{"kind":"no_carrier"},"run_lease":{"kind":"not_enforced"}}"#,
            ),
            br#"{"a":1,"b":2}"#,
        ),
    );
}

#[test]
fn the_isolated_run_frame_carries_a_refusal_of_stored_options() {
    assert_parent_bytes(
        &ParentFrame::Run {
            run: RunFrame {
                task_id: task_id(T5),
                task_name: "app.tasks.add".to_owned(),
                queue_name: default_queue(),
                attempt: AttemptNumber::SMALLEST,
                max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
                worker_id: 1,
                claim_generation: 7,
                begun_at: whole_second_claim_time(),
                retention_class_id: 1,
                tree_root: uuid::Uuid::from_u128(0x7007),
                operation_chain_root: uuid::Uuid::from_u128(0x7007),
                lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
                origin: 1,
                workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
                work: IsolatedWork::Refusal(StoredOptionsRefusal::TimeoutValueInvalid(
                    RefusalReason::new("timeout_micros is below 1000".to_owned()).unwrap(),
                )),
                trace: perennial_core_model::events::RunTrace::NoCarrier,
                input: TaskInputText::new("null".to_owned()),
            },
            run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
        },
        &framed(
            concat!(
                r#"{"kind":"run","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""task_name":"app.tasks.add","queue_name":"default","attempt":1,"max_retries":0,"#,
                r#""worker_id":1,"claim_generation":7,"#,
                r#""begun_at":"2026-11-16T09:30:00Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007007","origin":1,"workflow":{"kind":"not_in_workflow"},"lineage":{"rerun_epoch":null,"origin":{"kind":"sent_by_caller"},"root_origin":{"kind":"sent_by_caller"}},"#,
                r#""work":{"kind":"refusal","#,
                r#""refusal":{"kind":"value_invalid","reason":"timeout_micros is below 1000"}},"#,
                r#""trace":{"kind":"no_carrier"},"run_lease":{"kind":"not_enforced"}}"#,
            ),
            b"null",
        ),
    );
}

#[test]
fn the_shared_run_frame_carries_the_seat_work() {
    let frame = |work: SharedWork| ParentFrame::SharedRun {
        run: SharedRunFrame {
            dispatch: DispatchNumber::new(9).unwrap(),
            task_id: task_id(T5),
            task_name: "app.tasks.fetch".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
            worker_id: 1,
            claim_generation: 7,
            begun_at: whole_second_claim_time(),
            retention_class_id: 1,
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: 1,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work,
            trace: perennial_core_model::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    };
    let meta = |work: &str| {
        format!(
            concat!(
                r#"{{"kind":"shared_run","dispatch":9,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""task_name":"app.tasks.fetch","queue_name":"default","attempt":1,"max_retries":0,"#,
                r#""worker_id":1,"claim_generation":7,"#,
                r#""begun_at":"2026-11-16T09:30:00Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007007","origin":1,"workflow":{{"kind":"not_in_workflow"}},"lineage":{{"rerun_epoch":null,"origin":{{"kind":"sent_by_caller"}},"root_origin":{{"kind":"sent_by_caller"}}}},"work":{},"#,
                r#""trace":{{"kind":"no_carrier"}},"run_lease":{{"kind":"not_enforced"}}}}"#,
            ),
            work
        )
    };
    assert_parent_bytes(
        &frame(SharedWork::AsyncTask {
            timeout_micros: TaskTimeoutMicros::new(30_000_000).unwrap(),
            cancel_grace_micros: CancelGraceMicros::new(1_000_000).unwrap(),
        }),
        &framed(
            &meta(r#"{"kind":"task","timeout_micros":30000000,"cancel_grace_micros":1000000}"#),
            b"{}",
        ),
    );
    assert_parent_bytes(
        &frame(SharedWork::ThreadTask {
            timeout_micros: TaskTimeoutMicros::new(5_000_000).unwrap(),
        }),
        &framed(
            &meta(r#"{"kind":"thread_task","timeout_micros":5000000}"#),
            b"{}",
        ),
    );
    assert_parent_bytes(
        &frame(SharedWork::Refusal(
            StoredOptionsRefusal::CancelGraceInvalid(
                RefusalReason::new("no cancel_grace_micros".to_owned()).unwrap(),
            ),
        )),
        &framed(
            &meta(
                r#"{"kind":"refusal","refusal":{"kind":"grace_invalid","reason":"no cancel_grace_micros"}}"#,
            ),
            b"{}",
        ),
    );
}

#[test]
fn the_result_frame_carries_a_closed_run_end() {
    let frame = |end: RunEnd,
                 started_at: perennial_core_model::events::AttemptStart,
                 rss_reading: RssReading,
                 task_loop: NoLeftWork| {
        ChildFrame::Result(ResultFrame {
            task_id: task_id(T5),
            end,
            started_at,
            rss: rss_reading,
            task_loop,
            child: ChildAfterFrame::ServesOn,
        })
    };
    assert_child_bytes(
        &frame(
            RunEnd::Result(value(r#"{"ok":3}"#)),
            reported(),
            rss(30.5),
            NoLeftWork::NoTaskLoop,
        ),
        &framed(
            &format!(
                concat!(
                    r#"{{"kind":"result","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                    r#""end":{{"kind":"value"}},"started_at":{},"rss_mb":30.5,"#,
                    r#""task_loop":{{"kind":"none"}},"child":"serves_on"}}"#,
                ),
                REPORTED
            ),
            b"\0{\"ok\":3}",
        ),
    );
    assert_child_bytes(
        &frame(
            RunEnd::WorkerFailure(FailureDetail::new("encode failed".to_owned()).unwrap()),
            reported(),
            rss(31.0),
            NoLeftWork::NoTaskLoop,
        ),
        &framed(
            &format!(
                concat!(
                    r#"{{"kind":"result","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                    r#""end":{{"kind":"worker_failure","detail":"encode failed"}},"#,
                    r#""started_at":{},"rss_mb":31.0,"#,
                    r#""task_loop":{{"kind":"none"}},"child":"serves_on"}}"#,
                ),
                REPORTED
            ),
            b"",
        ),
    );
}

#[test]
fn the_shared_result_frame_carries_a_seat_end() {
    assert_child_bytes(
        &ChildFrame::SharedResult(SharedResultFrame {
            run: run_ref(9, T5),
            end: SeatEnd::TimedOut,
            started_at: reported(),
            rss: rss(31.0),
            child: ChildAfterFrame::ServesOn,
        }),
        &framed(
            &format!(
                concat!(
                    r#"{{"kind":"shared_result","dispatch":9,"#,
                    r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                    r#""end":{{"kind":"timed_out"}},"started_at":{},"rss_mb":31.0,"#,
                    r#""child":"serves_on"}}"#,
                ),
                REPORTED
            ),
            b"",
        ),
    );
    assert_child_bytes(
        &ChildFrame::SharedResult(SharedResultFrame {
            run: run_ref(9, T5),
            end: SeatEnd::Finished(RunEnd::Result(value("[1,2]"))),
            started_at: reported(),
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        }),
        &framed(
            &format!(
                concat!(
                    r#"{{"kind":"shared_result","dispatch":9,"#,
                    r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                    r#""end":{{"kind":"value"}},"started_at":{},"rss_mb":null,"#,
                    r#""child":"serves_on"}}"#,
                ),
                REPORTED
            ),
            b"\0[1,2]",
        ),
    );
}

/// A child whose core stopped says so in the frame that ends its run: the
/// release of a refused start, or the result of a body that finished.
#[test]
fn a_result_frame_names_a_child_that_ends_itself() {
    assert_child_bytes(
        &ChildFrame::Result(ResultFrame {
            task_id: task_id(T5),
            end: RunEnd::WorkerFailure(FailureDetail::new("core stopped".to_owned()).unwrap()),
            started_at: perennial_core_model::events::AttemptStart::NotReported,
            rss: RssReading::Unreadable,
            task_loop: NoLeftWork::NoTaskLoop,
            child: ChildAfterFrame::EndsItself,
        }),
        &framed(
            concat!(
                r#"{"kind":"result","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""end":{"kind":"worker_failure","detail":"core stopped"},"#,
                r#""started_at":{"kind":"not_reported"},"#,
                r#""rss_mb":null,"task_loop":{"kind":"none"},"child":"ends_itself"}"#,
            ),
            b"",
        ),
    );
    assert_child_bytes(
        &ChildFrame::SharedResult(SharedResultFrame {
            run: run_ref(9, T5),
            end: SeatEnd::Finished(RunEnd::Result(value("[1,2]"))),
            started_at: reported(),
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::EndsItself,
        }),
        &framed(
            &format!(
                concat!(
                    r#"{{"kind":"shared_result","dispatch":9,"#,
                    r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                    r#""end":{{"kind":"value"}},"started_at":{},"rss_mb":null,"#,
                    r#""child":"ends_itself"}}"#,
                ),
                REPORTED
            ),
            b"\0[1,2]",
        ),
    );
}

/// A result frame without `child`, or with a value outside it, is refused:
/// the parent never guesses whether a child serves on.
#[test]
fn a_result_frame_without_a_known_child_value_is_refused() {
    let without = format!(
        r#"{{"kind":"result","task_id":"{T1}","end":{{"kind":"worker_failure","detail":"x"}},"started_at":{{"kind":"not_reported"}},"rss_mb":null,"task_loop":{{"kind":"none"}}}}"#
    );
    assert_eq!(
        malformed_child(&framed(&without, b"")),
        MalformedFrame::MissingField {
            field: "child".to_owned(),
        },
    );
    let unknown = format!(
        r#"{{"kind":"shared_result","dispatch":1,"task_id":"{T1}","end":{{"kind":"timed_out"}},"started_at":{{"kind":"not_reported"}},"rss_mb":null,"child":"retires"}}"#
    );
    assert_eq!(
        malformed_child(&framed(&unknown, b"")),
        MalformedFrame::BrokenRule {
            field: "child".to_owned(),
            rule: "is not one of serves_on, ends_itself",
        },
    );
}

#[test]
fn reports_after_a_return_carry_what_the_body_returned() {
    let returned = BodyEnd::Result(value(r#"{"ok":null}"#));
    let left = LoopHoldsTasks::new(NonZeroU64::new(1).unwrap(), names(&["poll"])).unwrap();
    assert_child_bytes(
        &ChildFrame::BodyReturned(BodyReturnedFrame {
            task_id: task_id(T5),
            returned: returned.clone(),
            started_at: start_time(),
            left,
        }),
        &framed(
            concat!(
                r#"{"kind":"body_returned","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""returned":{"kind":"value"},"started_at":"2026-11-16T09:30:01.250Z","#,
                r#""left":{"count":1,"names":["poll"]}}"#,
            ),
            b"\0{\"ok\":null}",
        ),
    );
    assert_child_bytes(
        &ChildFrame::LeftoverCancel(LeftoverCancelFrame {
            run: run_ref(2, T5),
            returned: returned.clone(),
            started_at: start_time(),
        }),
        &framed(
            concat!(
                r#"{"kind":"leftover_cancel","dispatch":2,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""returned":{"kind":"value"},"started_at":"2026-11-16T09:30:01.250Z"}"#,
            ),
            b"\0{\"ok\":null}",
        ),
    );
    assert_child_bytes(
        &ChildFrame::LeftoverStuck(LeftoverStuckFrame {
            run: run_ref(2, T5),
            work: StuckWork::new(0, 2, Vec::new()).unwrap(),
            returned: BodyEnd::WorkerFailure(FailureDetail::new("x".to_owned()).unwrap()),
            started_at: start_time(),
        }),
        &framed(
            concat!(
                r#"{"kind":"leftover_stuck","dispatch":2,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""tasks":0,"executor_items":2,"names":[],"#,
                r#""returned":{"kind":"worker_failure","detail":"x"},"#,
                r#""started_at":"2026-11-16T09:30:01.250Z"}"#,
            ),
            b"",
        ),
    );
}

/// The run end of a result frame whose end object is `end`, or the refusal
/// of the frame.
fn run_end_of(end: &str) -> Result<RunEnd, MalformedFrame> {
    let meta = format!(
        r#"{{"kind":"result","task_id":"{T1}","end":{end},"started_at":{{"kind":"not_reported"}},"rss_mb":null,"task_loop":{{"kind":"none"}},"child":"serves_on"}}"#
    );
    match decode_child_bytes(&framed(&meta, b"")) {
        Ok(ChildFrame::Result(frame)) => Ok(frame.end),
        Ok(other) => panic!("expected a result frame, got {other:?}"),
        Err(ChildFrameRefusal::Malformed(malformed)) => Err(malformed),
        Err(other) => panic!("expected a malformed frame, got {other:?}"),
    }
}

/// A worker failure keeps its text verbatim, and retired `stopped_before_running`
/// is rejected as an unknown end kind in Protocol v11.
#[test]
fn a_worker_failure_keeps_its_text_and_stopped_before_running_is_refused() {
    for detail in ["Worker process crashed (no heartbeat)", "CLAIM_LOST"] {
        let frame = ChildFrame::Result(ResultFrame {
            task_id: task_id(T1),
            end: RunEnd::WorkerFailure(FailureDetail::new(detail.to_owned()).unwrap()),
            started_at: perennial_core_model::events::AttemptStart::NotReported,
            rss: RssReading::Unreadable,
            task_loop: NoLeftWork::NoTaskLoop,
            child: ChildAfterFrame::ServesOn,
        });
        let bytes = encode_child_frame(&frame).unwrap().to_bytes();
        assert_eq!(decode_child_bytes(&bytes).unwrap(), frame, "{detail}");
    }
    assert_eq!(
        run_end_of(r#"{"kind":"stopped_before_running","reason":"CLAIM_LOST"}"#),
        Err(MalformedFrame::UnknownKind {
            field: "end.kind".to_owned(),
            kind: BoundedText::cut("stopped_before_running"),
        })
    );
}

/// `begun_at` preserves sub-second precision across encode/decode.
#[test]
fn the_begun_at_timestamp_round_trips_exactly() {
    let begun_at = claim_time() + chrono::Duration::nanoseconds(789);
    let frame = ParentFrame::Run {
        run: RunFrame {
            task_id: task_id(T5),
            task_name: "t".to_owned(),
            queue_name: default_queue(),
            attempt: AttemptNumber::SMALLEST,
            max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
            worker_id: 1,
            claim_generation: 7,
            begun_at,
            retention_class_id: 1,
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: 1,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            trace: perennial_core_model::events::RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    };
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    match decode_parent_bytes(&bytes).unwrap() {
        ParentFrame::Run { run, .. } => assert_eq!(run.begun_at, begun_at),
        other => panic!("expected a run frame, got {other:?}"),
    }
}

/// Python writes `isoformat()`, with `+00:00`; the decoder reads `begun_at` with an offset too.
#[test]
fn a_begun_at_with_an_offset_is_read() {
    let run = framed(
        concat!(
            r#"{"kind":"run","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
            r#""task_name":"t","queue_name":"default","attempt":1,"max_retries":0,"#,
            r#""worker_id":1,"claim_generation":7,"#,
            r#""begun_at":"2026-11-16T09:30:00.123456+00:00","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007007","origin":1,"workflow":{"kind":"not_in_workflow"},"lineage":{"rerun_epoch":null,"origin":{"kind":"sent_by_caller"},"root_origin":{"kind":"sent_by_caller"}},"#,
            r#""work":{"kind":"run","cancel_grace_micros":5000000},"#,
            r#""trace":{"kind":"no_carrier"},"run_lease":{"kind":"not_enforced"}}"#,
        ),
        b"{}",
    );
    match decode_parent_bytes(&run).unwrap() {
        ParentFrame::Run { run, .. } => assert_eq!(run.begun_at, claim_time()),
        other => panic!("expected a run frame, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

#[test]
fn an_unknown_kind_is_malformed() {
    assert_eq!(
        malformed_child(&framed(r#"{"kind":"dance"}"#, b"")),
        MalformedFrame::UnknownKind {
            field: "kind".to_owned(),
            kind: BoundedText::cut("dance"),
        },
    );
}

#[test]
fn the_program_kind_rust_is_an_unknown_kind() {
    let init = framed_at_this_version(
        concat!(
            r#"{"kind":"init","protocol":<this version>,"program":{"kind":"rust"},"log_level":"info","#,
            r#""database":null,"process_name":"c"}"#,
        ),
        b"",
    );
    assert!(matches!(
        malformed_parent(&init),
        MalformedFrame::UnknownKind { .. }
    ));
}

#[test]
fn a_missing_field_is_named() {
    assert_eq!(
        malformed_child(&framed(r#"{"kind":"deadline_fired","dispatch":1}"#, b"")),
        MalformedFrame::MissingField {
            field: "task_id".to_owned(),
        },
    );
}

#[test]
fn a_field_outside_the_frame_is_refused() {
    let meta = format!(r#"{{"kind":"deadline_fired","dispatch":1,"task_id":"{T1}","x":1}}"#);
    assert_eq!(
        malformed_child(&framed(&meta, b"")),
        MalformedFrame::UnknownField {
            field: "x".to_owned(),
        },
    );
}

#[test]
fn a_nested_field_is_named_with_its_path() {
    let meta = format!(
        r#"{{"kind":"loop_blocked","culprit":{{"kind":"run","dispatch":0,"task_id":"{T1}"}},"blocked_micros":1000,"where":""}}"#
    );
    assert_eq!(
        malformed_child(&framed(&meta, b"")),
        MalformedFrame::OutOfBounds {
            field: "culprit.dispatch".to_owned(),
        },
    );
}

#[test]
fn a_repeated_key_is_refused() {
    assert!(matches!(
        malformed_parent(&framed(r#"{"kind":"stop","kind":"stop"}"#, b"")),
        MalformedFrame::MetadataNotJson(StrictJsonError::DuplicateKey { .. }),
    ));
}

#[test]
fn metadata_that_is_not_an_object_is_refused() {
    assert_eq!(
        malformed_parent(&framed("[1,2]", b"")),
        MalformedFrame::MetadataNotObject,
    );
}

#[test]
fn a_body_on_a_frame_without_one_is_refused() {
    assert_eq!(
        malformed_parent(&framed(r#"{"kind":"stop"}"#, b"x")),
        MalformedFrame::UnexpectedBody {
            kind: "stop",
            body_bytes: 1,
        },
    );
    let failed = format!(
        r#"{{"kind":"result","task_id":"{T1}","end":{{"kind":"worker_failure","detail":"boom"}},"started_at":{{"kind":"not_reported"}},"rss_mb":null,"task_loop":{{"kind":"none"}},"child":"serves_on"}}"#
    );
    assert_eq!(
        malformed_child(&framed(&failed, b"{}")),
        MalformedFrame::UnexpectedBody {
            kind: "worker_failure",
            body_bytes: 2,
        },
    );
}

#[test]
fn input_that_is_not_utf8_is_refused() {
    let meta = format!(
        r#"{{"kind":"run","task_id":"{T1}","task_name":"t","queue_name":"default","attempt":1,"max_retries":0,"worker_id":1,"claim_generation":7,"begun_at":"2026-11-16T09:30:00Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007007","origin":1,"workflow":{{"kind":"not_in_workflow"}},"lineage":{{"rerun_epoch":null,"origin":{{"kind":"sent_by_caller"}},"root_origin":{{"kind":"sent_by_caller"}}}},"work":{{"kind":"run","cancel_grace_micros":1000000}},"trace":{{"kind":"no_carrier"}},"run_lease":{{"kind":"not_enforced"}}}}"#
    );
    assert_eq!(
        malformed_parent(&framed(&meta, &[0x7b, 0xff])),
        MalformedFrame::BodyNotUtf8 { valid_up_to: 1 },
    );
}

#[test]
fn a_child_cannot_report_a_spawn_failure() {
    let meta =
        r#"{"kind":"boot_failed","cause":{"kind":"spawn_failed"},"error_name":"E","detail":"d"}"#;
    assert_eq!(
        malformed_child(&framed(meta, b"")),
        MalformedFrame::BrokenRule {
            field: "cause.kind".to_owned(),
            rule: "a child cannot report a spawn failure",
        },
    );
}

#[test]
fn a_boot_failure_text_over_its_bound_is_refused() {
    let meta = format!(
        r#"{{"kind":"boot_failed","cause":{{"kind":"app_load_failed"}},"error_name":"{}","detail":"d"}}"#,
        "E".repeat(MAX_BOOT_ERROR_NAME_CHARS + 1),
    );
    assert_eq!(
        malformed_child(&framed(&meta, b"")),
        MalformedFrame::OutOfBounds {
            field: "error_name".to_owned(),
        },
    );
}

#[test]
fn a_leftover_report_names_min_count_ten_tasks() {
    let meta = format!(
        r#"{{"kind":"left_work_stuck","task_id":"{T1}","still":{{"count":12,"names":["a","b","c"]}}}}"#
    );
    assert_eq!(
        malformed_child(&framed(&meta, b"")),
        MalformedFrame::BrokenRule {
            field: "still.names".to_owned(),
            rule: "must name min(count, 10) tasks",
        },
    );
    let zero = format!(
        r#"{{"kind":"left_work_stuck","task_id":"{T1}","still":{{"count":0,"names":[]}}}}"#
    );
    assert_eq!(
        malformed_child(&framed(&zero, b"")),
        MalformedFrame::OutOfBounds {
            field: "still.count".to_owned(),
        },
    );
}

#[test]
fn a_stuck_report_names_live_work() {
    let meta = format!(
        r#"{{"kind":"run_stuck","dispatch":1,"task_id":"{T1}","tasks":0,"executor_items":0,"names":[]}}"#
    );
    assert!(matches!(
        malformed_child(&framed(&meta, b"")),
        MalformedFrame::BrokenRule { .. },
    ));
    assert_eq!(
        StuckWork::new(0, 0, Vec::new()),
        Err(StuckWorkInvalid::NothingAlive)
    );
}

#[test]
fn seat_work_outside_its_bounds_is_refused() {
    let meta = format!(
        r#"{{"kind":"shared_run","dispatch":1,"task_id":"{T1}","task_name":"t","queue_name":"default","attempt":1,"max_retries":0,"worker_id":1,"claim_generation":7,"begun_at":"2026-11-16T09:30:00Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007007","origin":1,"workflow":{{"kind":"not_in_workflow"}},"lineage":{{"rerun_epoch":null,"origin":{{"kind":"sent_by_caller"}},"root_origin":{{"kind":"sent_by_caller"}}}},"work":{{"kind":"task","timeout_micros":999000,"cancel_grace_micros":1000000}},"trace":{{"kind":"no_carrier"}},"run_lease":{{"kind":"not_enforced"}}}}"#
    );
    assert_eq!(
        malformed_parent(&framed(&meta, b"{}")),
        MalformedFrame::OutOfBounds {
            field: "work.timeout_micros".to_owned(),
        },
    );
}

#[test]
fn a_negative_or_fractional_number_is_refused() {
    let negative = framed_at_this_version(
        r#"{"kind":"ready","protocol":<this version>,"pid":-1,"rss_mb":null}"#,
        b"",
    );
    assert_eq!(
        malformed_child(&negative),
        MalformedFrame::OutOfBounds {
            field: "pid".to_owned(),
        },
    );
    let fraction = framed_at_this_version(
        r#"{"kind":"ready","protocol":<this version>,"pid":1.5,"rss_mb":null}"#,
        b"",
    );
    assert_eq!(
        malformed_child(&fraction),
        MalformedFrame::WrongType {
            field: "pid".to_owned(),
            expected: ExpectedType::WholeNumber,
        },
    );
    let negative_rss = framed_at_this_version(
        r#"{"kind":"ready","protocol":<this version>,"pid":1,"rss_mb":-1.0}"#,
        b"",
    );
    assert_eq!(
        malformed_child(&negative_rss),
        MalformedFrame::OutOfBounds {
            field: "rss_mb".to_owned(),
        },
    );
}

#[test]
fn a_preload_frame_carries_no_body() {
    let (meta, _) = split(&hex(PY_PRELOAD_READY));
    assert_eq!(
        decode_preload_frame(&meta, b"x"),
        Err(MalformedFrame::UnexpectedBody {
            kind: "preload",
            body_bytes: 1,
        }),
    );
}

// ---------------------------------------------------------------------------
// Encoding bounds and value types
// ---------------------------------------------------------------------------

#[test]
fn metadata_over_its_bound_is_not_sent() {
    let argument_count = MAX_META_BYTES as usize / 1024 + 100;
    let long_argv = vec!["a".repeat(1024); argument_count];
    let frame = ParentFrame::Init(InitFrame {
        program: ChildProgram::Python(PythonProgram {
            app_locator: "app:app".to_owned(),
            imports: Vec::new(),
            sys_path_roots: Vec::new(),
            parent_sys_path: Vec::new(),
            parent_argv: long_argv,
        }),
        log_level: ChildLogLevel::Info,
        database: Some(ChildDatabaseInit {
            database_url: DatabaseUrl::new("postgresql://u@h/db".to_owned()),
            connection: ChildConnection::default(),
        }),
        process_name: "c".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: isolated_kind(),
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    });
    assert!(matches!(
        encode_parent_frame(&frame),
        Err(FrameEncodeError::MetadataOverBound { .. }),
    ));
}

#[test]
fn the_debug_form_of_the_database_url_hides_the_password() {
    let url = DatabaseUrl::new("postgresql://user:secret@host/db".to_owned());
    let shown = format!("{url:?}");
    assert!(!shown.contains("secret"), "{shown}");
}

#[test]
fn text_bounds_count_characters_not_bytes() {
    let two_byte_chars = "\u{e4}".repeat(MAX_LEFTOVER_NAME_CHARS);
    assert!(LeftoverName::new(two_byte_chars.clone()).is_ok());
    assert_eq!(
        LeftoverName::new(format!("{two_byte_chars}x")),
        Err(TextOverBound {
            chars: MAX_LEFTOVER_NAME_CHARS + 1,
            bound: MAX_LEFTOVER_NAME_CHARS,
        }),
    );
    assert_eq!(
        LeftoverName::cut(&format!("{two_byte_chars}x")).as_str(),
        two_byte_chars
    );
}

#[test]
fn value_types_hold_their_bounds() {
    assert!(ProcessId::new(0).is_none());
    assert!(ProcessId::new(u32::MAX).is_none());
    assert_eq!(ProcessId::new(42).unwrap().as_pid_t(), 42);
    assert!(DispatchNumber::new(0).is_none());
    assert!(RssMb::new(f64::NAN).is_none());
    assert!(RssMb::new(-0.5).is_none());
    assert!(TaskTimeoutMicros::new(999_999).is_none());
    assert!(TaskTimeoutMicros::new(4_294_967_295_000).is_some());
    assert!(TaskTimeoutMicros::new(4_294_967_295_001).is_none());
    assert!(CancelGraceMicros::new(0).is_none());
    assert!(CancelGraceMicros::new(1).is_some());
    assert!(CancelGraceMicros::new(4_294_967_295).is_some());
    assert!(CancelGraceMicros::new(4_294_967_296).is_some());
    assert!(CancelGraceMicros::new(5_184_000_000).is_some());
    assert!(CancelGraceMicros::new(i64::MAX as u64).is_some());
    assert!(CancelGraceMicros::new((i64::MAX as u64) + 1).is_none());
    assert!(AsyncSeats::new(1_001).is_none());
    assert!(ThreadSeats::new(257).is_none());
    assert!(PoolMinSize::new(0).is_some());
    assert!(PoolMaxSize::new(0).is_none());
}

#[test]
fn exit_codes_are_distinct_and_leave_the_worker_code_free() {
    let mut codes: Vec<i32> = ChildExitCode::ALL.iter().map(|code| code.code()).collect();
    codes.sort_unstable();
    codes.dedup();
    assert_eq!(codes.len(), ChildExitCode::ALL.len());
    assert!(!codes.contains(&crate::worker::liveness::SELF_STOPPED_BY_LIVENESS_EXIT_CODE));
    for code in ChildExitCode::ALL {
        assert_eq!(ChildExitCode::from_code(code.code()), Some(code));
    }
    assert_eq!(ChildExitCode::from_code(0), None);
    assert_eq!(ChildExitCode::from_code(1), None);
}

/// A child that ends at a defect of Perennial ends with 86 before any body of
/// a run began in it, and with the code of the defect after: the worker blames
/// no run for 86, and a lone run of a fresh child for the others.
#[test]
fn a_defect_exit_is_86_before_any_body_began_and_its_own_code_after() {
    for (defect, own) in [
        (DefectExit::CoreStopped, 80),
        (DefectExit::EnginePanicked, 84),
        (DefectExit::BadParentFrame, 72),
    ] {
        assert_eq!(
            defect.exit_code_given(BodyInProcess::NoneBegan).code(),
            86,
            "{defect:?}"
        );
        assert_eq!(
            defect.exit_code_given(BodyInProcess::OneBegan).code(),
            own,
            "{defect:?}"
        );
    }
}

#[test]
fn the_fail_closed_code_of_the_worker_process_is_not_a_command_code() {
    const COMMAND_CODES: [i32; 3] = [0, 1, 2];
    let code = crate::worker::liveness::SELF_STOPPED_BY_LIVENESS_EXIT_CODE;
    assert!(!COMMAND_CODES.contains(&code), "{code}");
}

/// The code of a child whose core stopped is a code of the protocol, apart
/// from the codes of the worker process.
#[test]
fn the_core_stopped_code_is_a_named_child_code() {
    assert_eq!(super::CORE_STOPPED_EXIT_CODE, 80);
    assert_eq!(
        ChildExitCode::from_code(super::CORE_STOPPED_EXIT_CODE),
        Some(ChildExitCode::CoreStopped)
    );
    assert_eq!(
        ChildExitCode::CoreStopped.code(),
        super::CORE_STOPPED_EXIT_CODE
    );
}

/// The code of a child that lost a seat is a code of the protocol, apart from
/// the codes of the worker process and from the other child codes.
#[test]
fn the_seat_lost_code_is_a_named_child_code() {
    assert_eq!(super::SEAT_LOST_EXIT_CODE, 85);
    assert_eq!(
        ChildExitCode::from_code(super::SEAT_LOST_EXIT_CODE),
        Some(ChildExitCode::SeatLost)
    );
    assert_eq!(ChildExitCode::SeatLost.code(), super::SEAT_LOST_EXIT_CODE);
}

/// The code of a child above its memory limit is a code of the protocol,
/// apart from the codes of the worker process and from the other child codes.
#[test]
fn the_memory_limit_code_is_a_named_child_code() {
    assert_eq!(super::MEMORY_LIMIT_EXIT_CODE, 81);
    assert_eq!(
        ChildExitCode::from_code(super::MEMORY_LIMIT_EXIT_CODE),
        Some(ChildExitCode::MemoryLimit)
    );
    assert_eq!(
        ChildExitCode::MemoryLimit.code(),
        super::MEMORY_LIMIT_EXIT_CODE
    );
}

// ---------------------------------------------------------------------------
// The step parser and the read plan
// ---------------------------------------------------------------------------

/// A frame with `meta_bytes` of metadata and `body_bytes` of body. The
/// parser does not decode the metadata, so its bytes need not be JSON.
fn sized_frame(meta_bytes: usize, body_bytes: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u32::try_from(meta_bytes).unwrap().to_be_bytes());
    bytes.extend_from_slice(&u64::try_from(body_bytes).unwrap().to_be_bytes());
    bytes.extend(std::iter::repeat_n(b'm', meta_bytes));
    bytes.extend(std::iter::repeat_n(b'b', body_bytes));
    bytes
}

#[test]
fn a_split_header_needs_the_whole_header() {
    let frame = sized_frame(10, 5);
    for at_hand in 0..HEADER_BYTES {
        assert_eq!(
            next_step(&frame, 0, at_hand),
            FrameStep::NeedBytes {
                wanted: HEADER_BYTES
            }
        );
    }
    assert_eq!(
        next_step(&frame, 0, HEADER_BYTES),
        FrameStep::NeedBytes {
            wanted: frame.len()
        }
    );
}

#[test]
fn a_whole_frame_names_where_its_parts_are() {
    let start = 100;
    let mut buffer = vec![b'x'; start];
    buffer.extend(sized_frame(10, 5));
    assert_eq!(
        next_step(&buffer, start, buffer.len()),
        FrameStep::WholeFrame {
            meta_at: start + HEADER_BYTES,
            body_at: start + HEADER_BYTES + 10,
            frame_end: buffer.len(),
        }
    );
}

#[test]
fn a_body_over_the_threshold_is_read_directly() {
    let frame = sized_frame(10, DIRECT_BODY_BYTES + 1);
    assert_eq!(
        next_step(&frame, 0, HEADER_BYTES + 9),
        FrameStep::NeedBytes {
            wanted: HEADER_BYTES + 10
        }
    );
    assert_eq!(
        next_step(&frame, 0, frame.len() - 1),
        FrameStep::ReadBodyDirectly {
            meta_at: HEADER_BYTES,
            body_at: HEADER_BYTES + 10,
            body_bytes: DIRECT_BODY_BYTES + 1,
        }
    );
    let at_threshold = sized_frame(10, DIRECT_BODY_BYTES);
    assert_eq!(
        next_step(&at_threshold, 0, at_threshold.len() - 1),
        FrameStep::NeedBytes {
            wanted: at_threshold.len()
        }
    );
}

#[test]
fn a_header_over_the_bounds_is_refused_before_allocation() {
    let over = |meta_bytes: u32, body_bytes: u64| {
        let mut header = [0_u8; HEADER_BYTES];
        header[..4].copy_from_slice(&meta_bytes.to_be_bytes());
        header[4..].copy_from_slice(&body_bytes.to_be_bytes());
        parse_header(header)
    };
    assert!(over(MIN_META_BYTES - 1, 0).is_err());
    assert!(over(MAX_META_BYTES + 1, 0).is_err());
    assert!(over(MIN_META_BYTES, MAX_BODY_BYTES + 1).is_err());
    assert!(over(MAX_META_BYTES, MAX_BODY_BYTES).is_ok());
}

#[test]
fn read_plans_grow_only_to_the_bytes_wanted() {
    assert_eq!(
        plan_read(FRAME_READ_BUFFER_BYTES, 0, 0, HEADER_BYTES),
        ReadPlan::ReadFromFront
    );
    assert_eq!(
        plan_read(FRAME_READ_BUFFER_BYTES, 10, 20, 30),
        ReadPlan::ReadIntoTail
    );
    assert_eq!(
        plan_read(
            FRAME_READ_BUFFER_BYTES,
            FRAME_READ_BUFFER_BYTES - 5,
            FRAME_READ_BUFFER_BYTES - 1,
            20
        ),
        ReadPlan::MoveToFront
    );
    assert_eq!(
        plan_read(FRAME_READ_BUFFER_BYTES, 0, 10, FRAME_READ_BUFFER_BYTES + 1),
        ReadPlan::MoveAndGrow {
            buffer_bytes: FRAME_READ_BUFFER_BYTES + 1
        }
    );
}

// ---------------------------------------------------------------------------
// The read buffer
// ---------------------------------------------------------------------------

/// Feed `stream` to a reader in reads of the sizes in `reads`, in turn, and
/// collect every frame.
fn read_all(stream: &[u8], reads: &[usize]) -> Vec<RawFrame> {
    let mut reader = FrameReader::new();
    let mut frames = Vec::new();
    let mut fed = 0;
    let mut turn = 0;
    while fed < stream.len() {
        while let Some(frame) = reader.next_frame().unwrap() {
            frames.push(frame);
        }
        let space = reader.read_space();
        let count = reads[turn % reads.len()]
            .min(space.len())
            .min(stream.len() - fed);
        space[..count].copy_from_slice(&stream[fed..fed + count]);
        reader.arrived(count);
        fed += count;
        turn += 1;
    }
    while let Some(frame) = reader.next_frame().unwrap() {
        frames.push(frame);
    }
    assert!(!reader.has_partial_frame());
    assert_eq!(
        reader.bytes_received(),
        u64::try_from(stream.len()).unwrap()
    );
    frames
}

#[test]
fn the_reader_gives_every_frame_in_order_for_any_read_size() {
    let large_body: Vec<u8> = (0..DIRECT_BODY_BYTES * 3 + 7)
        .map(|at| u8::try_from(at % 251).unwrap())
        .collect();
    let parts: Vec<(&str, Vec<u8>)> = vec![
        (r#"{"kind":"stop"}"#, Vec::new()),
        (r#"{"kind":"a"}"#, b"0123456789".to_vec()),
        (r#"{"kind":"large"}"#, large_body),
        (r#"{"kind":"b"}"#, b"x".to_vec()),
    ];
    let stream: Vec<u8> = parts
        .iter()
        .flat_map(|(meta, body)| framed(meta, body))
        .collect();
    for reads in [
        vec![1],
        vec![7, 13],
        vec![HEADER_BYTES],
        vec![4096, 3],
        vec![DIRECT_BODY_BYTES, 1],
        vec![usize::MAX],
    ] {
        let frames = read_all(&stream, &reads);
        assert_eq!(frames.len(), parts.len(), "reads {reads:?}");
        for (frame, (meta, body)) in frames.iter().zip(&parts) {
            assert_eq!(frame.meta, meta.as_bytes(), "reads {reads:?}");
            assert_eq!(&frame.body, body, "reads {reads:?}");
        }
    }
}

#[test]
fn the_reader_refuses_a_header_over_the_bounds() {
    let mut reader = FrameReader::new();
    let mut header = [0_u8; HEADER_BYTES];
    header[..4].copy_from_slice(&(MAX_META_BYTES + 1).to_be_bytes());
    let space = reader.read_space();
    space[..HEADER_BYTES].copy_from_slice(&header);
    reader.arrived(HEADER_BYTES);
    assert_eq!(
        reader.next_frame(),
        Err(FrameOverBound {
            meta_bytes: MAX_META_BYTES + 1,
            body_bytes: 0,
        })
    );
}

#[test]
fn the_reader_knows_a_partial_frame() {
    let mut reader = FrameReader::new();
    assert!(!reader.has_partial_frame());
    let frame = framed(r#"{"kind":"stop"}"#, b"");
    let space = reader.read_space();
    space[..5].copy_from_slice(&frame[..5]);
    reader.arrived(5);
    assert_eq!(reader.next_frame(), Ok(None));
    assert!(reader.has_partial_frame());
}

/// The body of a rerun gets the operation key of its chain root: the frame
/// carries the root that the claim read, and the facts of the body give it.
#[test]
fn a_run_frame_gives_the_body_the_operation_key_of_the_chain_root_of_its_claim() {
    let root = uuid::Uuid::from_u128(0x7008);
    let frame = RunFrame {
        task_id: task_id(T5),
        task_name: "app.tasks.add".to_owned(),
        queue_name: default_queue(),
        attempt: AttemptNumber::SMALLEST,
        max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
        worker_id: 1,
        claim_generation: 7,
        begun_at: claim_time(),
        retention_class_id: 1,
        tree_root: uuid::Uuid::from_u128(0x7007),
        operation_chain_root: root,
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        origin: 1,
        workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
        work: IsolatedWork::Run {
            cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
            )
            .expect("default grace"),
        },
        trace: perennial_core_model::events::RunTrace::NoCarrier,
        input: TaskInputText::new("{}".to_owned()),
    };
    let encoded = encode_parent_frame(&ParentFrame::Run {
        run: frame,
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    })
    .expect("a run frame encodes")
    .to_bytes();
    let Ok(ParentFrame::Run { run, .. }) = decode_parent_bytes(&encoded) else {
        panic!("a run frame decodes");
    };
    assert_eq!(run.task_attempt().operation_key(), root.to_string());
    assert_ne!(run.task_attempt().operation_key(), run.task_id.to_string());
}
