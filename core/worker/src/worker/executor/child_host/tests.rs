//! Tests of the child host: the arguments, the exit codes, the result
//! envelope, the run gate of thread seats, the end of a run on a seat, the
//! poll watch and the host loop watch, and the blocking frame read.

use std::ffi::OsString;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::event_loop::{HostCulprit, HostLoopWatched, WatchPasses};
use super::host::exit_of_serve;
use super::link::{read_frame, start_control_thread, ReadEnd};
use super::run::{error_end_under, refusal_end, result_end};
use super::seats::{
    end_seat_run, end_seat_run_blocking, stop_end, BodyStart, DeadlineFire, GateCancel, GateEnd,
    InFlightRuns, PollWatch, RunGate,
};
use super::*;
use crate::worker::executor::child_host::frame_writer::{FrameWriter, QueuedFrames};
use crate::worker::executor::protocol::{
    encode_parent_frame, note_a_body_began, BodyInProcess, CancelRunCause, ChildFrame, FrameReader,
    LoopCulprit, ParentFrame, RefusalReason, ReportedError, RunEnd, RunRef, SeatEnd,
    SharedResultFrame, StoredOptionsRefusal, BAD_PARENT_FRAME_EXIT_CODE,
    DEFECT_BEFORE_ANY_BODY_EXIT_CODE, LOOP_BLOCK_LIMIT, PARENT_GONE_EXIT_CODE,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;
use perennial_core_model::core::codec::user_value::MAX_VALUE_JSON_DEPTH;
use perennial_core_model::core::codec::{JsonText, MAX_JSON_DEPTH};
use perennial_core_model::core::reported_work::{DispatchNumber, RssReading};
use perennial_core_model::core::task::error::{OperationalCode, TaskError};
use perennial_core_model::core::task::fn_trait::RawTaskResult;
use perennial_core_model::core::task::result::TaskResult;
use perennial_core_model::core::task::{
    result_over_bound_message, ResultBlocks, MAX_RESULT_VALUE_BYTES,
};
use perennial_core_model::core::value_codec::VALUE_CODEC_HEADER_LENGTH;
use perennial_core_model::events::AttemptStart;
use perennial_core_model::model_test_support::allocator::{
    held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
};
use perennial_core_model::process_exit::{ExitDrain, ProcessExit};

/// The polls of a wait for a seat to free its run, and the time between two.
const SEAT_FREE_POLLS: u32 = 400;
const SEAT_FREE_POLL_INTERVAL: Duration = Duration::from_millis(25);

fn arguments(texts: &[&str]) -> Vec<OsString> {
    texts.iter().map(OsString::from).collect()
}

#[test]
fn a_binary_without_the_marker_runs_as_the_worker() {
    assert_eq!(child_mode(arguments(&["app"])), ChildMode::Worker);
    assert_eq!(
        child_mode(arguments(&["app", "worker", "--queues", "a"])),
        ChildMode::Worker
    );
    assert_eq!(child_mode(Vec::<OsString>::new()), ChildMode::Worker);
}

#[test]
fn the_marker_takes_the_socket_and_the_worker_pid() {
    match child_mode(arguments(&["app", CHILD_MODE_ARGUMENT, "7", "4242"])) {
        ChildMode::Child(args) => {
            assert_eq!(args.socket_fd, 7);
            assert_eq!(args.socket_fd(), 7);
            assert_eq!(args.worker_pid.get(), 4242);
        }
        other => panic!("expected child mode, got {other:?}"),
    }
}

#[test]
fn child_mode_arguments_that_cannot_be_used_are_named() {
    assert_eq!(
        child_mode(arguments(&["app", CHILD_MODE_ARGUMENT, "7"])),
        ChildMode::BadArguments(ChildArgsError::Missing)
    );
    assert_eq!(
        child_mode(arguments(&["app", CHILD_MODE_ARGUMENT, "seven", "4242"])),
        ChildMode::BadArguments(ChildArgsError::SocketNotADescriptor {
            found: "seven".to_owned()
        })
    );
    assert_eq!(
        child_mode(arguments(&["app", CHILD_MODE_ARGUMENT, "-1", "4242"])),
        ChildMode::BadArguments(ChildArgsError::SocketNotADescriptor {
            found: "-1".to_owned()
        })
    );
    assert_eq!(
        child_mode(arguments(&["app", CHILD_MODE_ARGUMENT, "7", "0"])),
        ChildMode::BadArguments(ChildArgsError::WorkerPidNotAPid {
            found: "0".to_owned()
        })
    );
    assert_eq!(
        child_mode(arguments(&["app", CHILD_MODE_ARGUMENT, "7", "4242", "x"])),
        ChildMode::BadArguments(ChildArgsError::ExtraArgument {
            found: "x".to_owned()
        })
    );
}

/// The code of each end of a child. An end at a defect of Perennial has its
/// own code when a body of a run began in the child before, and 86 when none
/// did.
#[test]
fn every_end_has_its_protocol_code() {
    assert_eq!(ChildHostExit::Stopped.exit_code(), 0);
    assert_eq!(ChildHostExit::ParentGone.exit_code(), 71);
    assert_eq!(ChildHostExit::BadArguments.exit_code(), 73);
    assert_eq!(ChildHostExit::BootFailed.exit_code(), 75);
    assert_eq!(ChildHostExit::ProtocolMismatch.exit_code(), 78);
    assert_eq!(ChildHostExit::MemoryLimit.exit_code(), 81);
    assert_eq!(ChildHostExit::ChildHookFailed.exit_code(), 173);
    for (body, core_stopped, engine_panicked, bad_parent_frame) in [
        (BodyInProcess::OneBegan, 80, 84, 72),
        (BodyInProcess::NoneBegan, 86, 86, 86),
    ] {
        assert_eq!(ChildHostExit::CoreStopped(body).exit_code(), core_stopped);
        assert_eq!(
            ChildHostExit::EnginePanicked(body).exit_code(),
            engine_panicked
        );
        assert_eq!(
            ChildHostExit::BadParentFrame(body).exit_code(),
            bad_parent_frame
        );
    }
}

/// The task name that the tests of the result envelope pass to `result_end`.
const RESULT_TASK_NAME: &str = "app.tasks.work";

fn envelope_of(end: RunEnd) -> String {
    match end {
        RunEnd::Result(envelope) => envelope.to_envelope_text(),
        other => panic!("expected a result envelope, got {other:?}"),
    }
}

/// A body that returned at a worker drain has no envelope: its end releases
/// the attempt.
#[test]
fn a_stop_request_returned_at_a_drain_is_the_end_that_releases_the_attempt() {
    assert_eq!(
        result_end(RESULT_TASK_NAME, RawTaskResult::StopRequested),
        RunEnd::StoppedAtDrain
    );
}

#[test]
fn a_value_becomes_the_ok_envelope_with_its_text_kept() {
    let envelope = envelope_of(result_end(
        RESULT_TASK_NAME,
        RawTaskResult::Ok(ResultBlocks::from_vec(br#"{"b":1,"a":2}"#.to_vec())),
    ));
    // The form of Python 0.7.0 `dumps_json(encode_task_result(..))`.
    assert_eq!(
        envelope,
        r#"{"__h_task_result__":true,"ok":{"b":1,"a":2},"err":null}"#
    );
}

#[test]
fn a_value_that_is_not_json_is_refused_by_storage() {
    let envelope = envelope_of(result_end(
        RESULT_TASK_NAME,
        RawTaskResult::Ok(ResultBlocks::from_vec(b"{not json".to_vec())),
    ));
    let parsed: TaskResult<serde_json::Value> = serde_json::from_str(&envelope).unwrap();
    match parsed {
        TaskResult::Err(error) => {
            assert_eq!(error.error_code.to_string(), "RETURN_TEXT_NOT_JSON");
        }
        TaskResult::Ok(_) => panic!("expected an error envelope"),
    }
}

/// The result of a body is written in blocks, and no byte of it is copied:
/// `result_end` of a 4 MiB value holds about one pointer's worth of new
/// heap, at its end and at its peak. Building the envelope as one text would
/// hold the 4 MiB again. The bytes of the blocks in order are the envelope.
#[test]
fn result_end_copies_no_byte_of_the_result() {
    const RESULT_BYTES: usize = 4 << 20;
    const FIXED_BOOKKEEPING_BYTES: isize = 4096;
    let mut returned = Vec::with_capacity(RESULT_BYTES);
    returned.push(b'"');
    returned.resize(RESULT_BYTES - 1, b'a');
    returned.push(b'"');
    let before = held_bytes_of_this_thread();
    start_peak_of_this_thread();

    let end = result_end(
        RESULT_TASK_NAME,
        RawTaskResult::Ok(ResultBlocks::from_vec(returned)),
    );

    let peak = peak_bytes_of_this_thread() - before;
    let kept = held_bytes_of_this_thread() - before;
    assert!(
        peak < FIXED_BOOKKEEPING_BYTES,
        "result_end held {peak} more heap bytes at its peak for a result of {RESULT_BYTES} bytes"
    );
    assert!(
        kept < FIXED_BOOKKEEPING_BYTES,
        "result_end kept {kept} more heap bytes for a result of {RESULT_BYTES} bytes"
    );
    match end {
        RunEnd::Result(envelope) => {
            assert_eq!(
                envelope.byte_len(),
                RESULT_BYTES + VALUE_CODEC_HEADER_LENGTH
            );
        }
        other => panic!("expected a result envelope, got {other:?}"),
    }
}

/// White space around the value of a body is not part of its envelope.
#[test]
fn the_white_space_around_a_returned_value_is_not_in_its_envelope() {
    let envelope = envelope_of(result_end(
        RESULT_TASK_NAME,
        RawTaskResult::Ok(ResultBlocks::from_vec(
            b" \n\t{\"b\": 1, \"a\": 2}\r\n ".to_vec(),
        )),
    ));
    assert_eq!(
        envelope,
        r#"{"__h_task_result__":true,"ok":{"b": 1, "a": 2},"err":null}"#
    );
}

/// The data and the message of the over-bound error of `RESULT_TASK_NAME`
/// in `envelope`. Panics when the envelope is not that error.
fn over_bound_parts(envelope: &str) -> (serde_json::Value, String) {
    let parsed: TaskResult<serde_json::Value> = serde_json::from_str(envelope).unwrap();
    match parsed {
        TaskResult::Err(error) => {
            assert_eq!(error.error_code.to_string(), "RESULT_TOO_LARGE");
            let message = error.message.expect("the error has a message");
            let data: serde_json::Value = error
                .data
                .expect("the error names the bound")
                .decode()
                .expect("the data is JSON");
            (data, message)
        }
        TaskResult::Ok(_) => panic!("expected an error envelope"),
    }
}

/// A value text above `MAX_RESULT_VALUE_BYTES` and still within the frame
/// body bound (its envelope is 1 byte over) ends `RESULT_TOO_LARGE`
/// with the bound of the host in its data and its message. The bytes are
/// zeros, which are not JSON: the length decides before a byte is read.
#[test]
fn a_value_within_the_envelope_of_the_frame_bound_is_refused_by_its_length() {
    let above =
        usize::try_from(MAX_RESULT_VALUE_BYTES).expect("the bound fits the address space") + 1;
    assert!(u64::try_from(above).unwrap() <= MAX_BODY_BYTES);
    let envelope = envelope_of(result_end(
        RESULT_TASK_NAME,
        RawTaskResult::Ok(ResultBlocks::from_vec(vec![0_u8; above])),
    ));

    let (data, message) = over_bound_parts(&envelope);

    assert_eq!(
        data,
        serde_json::json!({
            "task_name": RESULT_TASK_NAME,
            "result_bytes_above": MAX_RESULT_VALUE_BYTES,
            "refused_outcome": "value",
        })
    );
    assert_eq!(
        message,
        format!("the result is above the {MAX_RESULT_VALUE_BYTES} byte bound")
    );
}

/// A body that ended its output at the bound of its blocks
/// ([`RawTaskResult::OverBound`]) ends the run with the same error as a value
/// that is read to be above it: the task name and the bound come from the
/// host. The blocks had a bound of 4, and the stored bound is the host's.
#[test]
fn an_over_bound_outcome_is_a_serialization_error_with_the_task_name_of_the_host() {
    let mut output = ResultBlocks::with_bound(4);
    let over = output.append(b"12345").unwrap_err();
    let envelope = envelope_of(result_end(RESULT_TASK_NAME, RawTaskResult::OverBound(over)));

    let (data, message) = over_bound_parts(&envelope);

    assert_eq!(
        data,
        serde_json::json!({
            "task_name": RESULT_TASK_NAME,
            "result_bytes_above": MAX_RESULT_VALUE_BYTES,
            "refused_outcome": "value",
        })
    );
    assert_eq!(message, result_over_bound_message());
}

/// An error envelope above the bound is the over-bound error for an error:
/// it keeps the code of the refused error in its data, for a built-in code
/// and for a custom code, and it names an error, not a value.
#[test]
fn an_error_above_the_bound_keeps_its_code_in_the_over_bound_data() {
    let custom = TaskError::custom("PAYMENT_DECLINED", "x".repeat(4096)).expect("a custom code");
    let built_in = TaskError::built_in(OperationalCode::UnhandledException, "x".repeat(4096));
    for (error, code) in [
        (built_in, "UNHANDLED_EXCEPTION"),
        (custom, "PAYMENT_DECLINED"),
    ] {
        let envelope = envelope_of(error_end_under(RESULT_TASK_NAME, error, 1024));

        let (data, message) = over_bound_parts(&envelope);

        assert_eq!(
            data,
            serde_json::json!({
                "task_name": RESULT_TASK_NAME,
                "result_bytes_above": MAX_RESULT_VALUE_BYTES,
                "refused_outcome": "error",
                "refused_error_code": code,
            })
        );
        assert_eq!(message, result_over_bound_message());
    }
}

/// An error envelope at the bound is stored as it is.
#[test]
fn an_error_within_the_bound_is_stored_whole() {
    let error = TaskError::built_in(OperationalCode::UnhandledException, "boom");
    let whole = envelope_of(error_end_under(RESULT_TASK_NAME, error.clone(), u64::MAX));
    let at_the_bound = u64::try_from(whole.len()).expect("a length fits u64");

    let kept = envelope_of(error_end_under(RESULT_TASK_NAME, error, at_the_bound));

    assert_eq!(kept, whole);
}

/// Each error that a body can end with reads in the worker, so no mistake of a
/// task author makes a bad frame of the child: data that no value may have,
/// data at the depth bound, the longest code, and texts with every kind of
/// character.
#[test]
fn every_error_that_a_body_can_end_with_reads_in_the_worker() {
    let nested = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    let data = [
        nested(MAX_VALUE_JSON_DEPTH),
        nested(MAX_VALUE_JSON_DEPTH + 1),
        nested(MAX_JSON_DEPTH),
        r#"{"__h_task_result__":true}"#.to_owned(),
        "340282366920938463463374607431768211455".to_owned(),
        "null".to_owned(),
    ];
    let mut errors: Vec<TaskError> = data
        .iter()
        .map(|text| {
            let mut error = TaskError::custom("DECLARED", "with data").expect("a custom code");
            error.data = Some(JsonText::parse(text).expect("strict JSON"));
            error
        })
        .collect();
    errors.push(TaskError::custom("C".repeat(64), "\0\u{1f}\"\\ é \u{2028}").expect("a code"));
    errors.push(TaskError::built_in(OperationalCode::UnhandledException, ""));

    for error in errors {
        let envelope = envelope_of(result_end(
            RESULT_TASK_NAME,
            RawTaskResult::Err(error.clone()),
        ));
        let read = ReportedError::read(envelope);
        assert!(read.is_ok(), "{error:?}: {read:?}");
    }
}

/// The error envelope of a run is above its bound, and only for an error: the
/// stored code of the over-bound error is `RESULT_TOO_LARGE`, so
/// no retry rule that lists the refused code applies.
#[test]
fn the_over_bound_error_of_an_error_is_stored_as_a_result_too_large() {
    let error = TaskError::built_in(OperationalCode::UnhandledException, "x".repeat(4096));
    let envelope = envelope_of(error_end_under(RESULT_TASK_NAME, error, 1024));
    let parsed: TaskResult<serde_json::Value> = serde_json::from_str(&envelope).unwrap();
    match parsed {
        TaskResult::Err(stored) => {
            assert_eq!(stored.error_code.to_string(), "RESULT_TOO_LARGE");
        }
        TaskResult::Ok(_) => panic!("expected an error envelope"),
    }
}

/// The largest error envelope that the Rust client writes fits
/// `MIN_STORED_SIZE`: each text of a panic at its cut, each byte a control
/// character that JSON writes as `\u00XX` (6 bytes), and the longest task
/// name and module.
#[test]
fn the_largest_panic_envelope_fits_the_least_stored_size() {
    use perennial_core_model::core::task::exception_text::{
        cut_exception_text_head, ExceptionTextBound, MAX_EXCEPTION_TEXT_BYTES, MAX_TRACEBACK_BYTES,
    };
    use perennial_core_model::core::task::fn_trait::TaskModule;
    use perennial_core_model::core::task::MIN_STORED_SIZE;

    let longest_name: &'static str = Box::leak("\u{1}".repeat(255).into_boxed_str());
    let record = super::panic::PanicRecord {
        text: cut_exception_text_head(
            "\u{1}".repeat(MAX_EXCEPTION_TEXT_BYTES + 1),
            ExceptionTextBound::Text,
        ),
        backtrace: super::panic::backtrace_record("\u{1}".repeat(MAX_TRACEBACK_BYTES + 1)),
    };
    let error = super::panic::panic_error(longest_name, TaskModule::Path(longest_name), record);

    let envelope = perennial_core_model::core::codec::task_result_to_json_string(&TaskResult::<
        serde_json::Value,
    >::Err(error))
    .expect("a task error encodes");

    assert!(
        u64::try_from(envelope.len()).expect("a length fits u64") <= MIN_STORED_SIZE,
        "{} bytes",
        envelope.len()
    );
}

#[test]
fn a_task_error_becomes_the_error_envelope() {
    let error = TaskError::built_in(OperationalCode::UnhandledException, "boom");
    let envelope = envelope_of(result_end(RESULT_TASK_NAME, RawTaskResult::Err(error)));
    assert!(
        envelope.starts_with(r#"{"__h_task_result__":true,"ok":null,"err":{"#),
        "{envelope}"
    );
    assert!(envelope.contains("UNHANDLED_EXCEPTION"), "{envelope}");
}

#[test]
fn a_refusal_fails_the_task_with_its_reason() {
    let envelope = envelope_of(refusal_end(
        "app.tasks.work",
        &StoredOptionsRefusal::TimeoutValueInvalid(RefusalReason::cut(
            "stored timeout_micros is below 1000000 microseconds",
        )),
    ));
    assert!(
        envelope.contains("TASK_RUN_RECORD_UNREADABLE"),
        "{envelope}"
    );
    assert!(
        envelope.contains("stored timeout_micros is below 1000000 microseconds"),
        "{envelope}"
    );
}

/// The body of a thread run returns first: a later deadline and a later
/// operator cancel change nothing.
#[test]
fn a_thread_run_whose_body_returned_first_ignores_the_deadline_and_a_cancel() {
    let gate = RunGate::new();
    assert_eq!(gate.begin_body(), BodyStart::Start);
    assert_eq!(gate.finish(), GateEnd::Returned);
    assert_eq!(gate.fire_deadline(), DeadlineFire::Lost);
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::RunEnded);
}

/// The deadline of a thread run fires first: the return reads it, and a
/// later operator cancel is ignored.
#[test]
fn a_thread_run_whose_deadline_fired_first_ignores_a_cancel() {
    let gate = RunGate::new();
    assert_eq!(gate.begin_body(), BodyStart::Start);
    assert_eq!(gate.fire_deadline(), DeadlineFire::Won);
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::RunEnded);
    assert_eq!(gate.fire_deadline(), DeadlineFire::Lost);
    assert_eq!(gate.finish(), GateEnd::DeadlineFired);
}

/// An operator cancel of a thread run whose body runs wins over a later
/// deadline, and the return reads it.
#[test]
fn an_operator_cancel_while_the_thread_body_runs_wins_over_the_deadline() {
    let gate = RunGate::new();
    assert_eq!(gate.begin_body(), BodyStart::Start);
    assert_eq!(
        gate.cancel(CancelRunCause::Operator),
        GateCancel::BodyRunning
    );
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::RunEnded);
    assert_eq!(gate.fire_deadline(), DeadlineFire::AfterStop);
    assert_eq!(
        gate.finish(),
        GateEnd::CancelFired {
            cause: CancelRunCause::Operator
        }
    );
}

/// The stop of a lost claim of a thread run whose body runs wins over a
/// later deadline and a later operator cancel, and the return reads it
/// with its own cause: the body ends as a lost claim, not as cancelled.
#[test]
fn a_lost_claim_while_the_thread_body_runs_is_read_with_its_cause() {
    let gate = RunGate::new();
    assert_eq!(gate.begin_body(), BodyStart::Start);
    assert_eq!(
        gate.cancel(CancelRunCause::ClaimLost),
        GateCancel::BodyRunning
    );
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::RunEnded);
    assert_eq!(gate.fire_deadline(), DeadlineFire::AfterStop);
    assert_eq!(
        gate.finish(),
        GateEnd::CancelFired {
            cause: CancelRunCause::ClaimLost
        }
    );
}

/// Each stop of the parent while the body runs leaves the time limit of the
/// body in place. A stop in the end path does not bring it back: the body
/// returned.
#[test]
fn a_stop_does_not_remove_the_deadline_of_a_running_thread_body() {
    for cause in [
        CancelRunCause::Operator,
        CancelRunCause::ClaimLost,
        CancelRunCause::WakeUpTimeLimit,
        CancelRunCause::WorkflowEnding,
        CancelRunCause::WorkflowStopSteps,
        CancelRunCause::RunCancel,
    ] {
        let running = RunGate::new();
        assert_eq!(running.begin_body(), BodyStart::Start);
        assert_eq!(running.cancel(cause), GateCancel::BodyRunning, "{cause:?}");
        assert_eq!(
            running.fire_deadline(),
            DeadlineFire::AfterStop,
            "{cause:?}"
        );
        assert_eq!(running.finish(), GateEnd::CancelFired { cause });

        let returned = RunGate::new();
        assert_eq!(returned.begin_body(), BodyStart::Start);
        let _latched = returned.enter_end_path();
        assert_eq!(returned.cancel(cause), GateCancel::EndPath, "{cause:?}");
        assert_eq!(returned.fire_deadline(), DeadlineFire::Lost, "{cause:?}");
    }
}

/// An operator cancel before the body starts keeps the body from starting,
/// also for a run that ends with no body.
#[test]
fn an_operator_cancel_before_the_thread_body_keeps_it_from_starting() {
    let gate = RunGate::new();
    assert_eq!(
        gate.cancel(CancelRunCause::Operator),
        GateCancel::BeforeBody
    );
    assert_eq!(gate.begin_body(), BodyStart::CancelledBeforeBody);

    let no_body = RunGate::new();
    assert_eq!(
        no_body.cancel(CancelRunCause::Operator),
        GateCancel::BeforeBody
    );
    assert_eq!(no_body.end_without_body(), BodyStart::CancelledBeforeBody);
}

/// A thread run that ends with no body closes its gate to a later cancel.
#[test]
fn a_thread_run_with_no_body_ignores_a_later_cancel() {
    let gate = RunGate::new();
    assert_eq!(gate.end_without_body(), BodyStart::Start);
    assert_eq!(gate.cancel(CancelRunCause::Operator), GateCancel::RunEnded);
}

fn seat_run(number: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(number).expect("a dispatch number"),
        task_id: Uuid::from_u128(u128::from(number)),
    }
}

/// The end of `run` on a seat.
fn seat_end(run: RunRef) -> SharedResultFrame {
    SharedResultFrame {
        run,
        end: SeatEnd::TimedOut,
        started_at: AttemptStart::NotReported,
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    }
}

/// A writer whose queue of one frame holds a frame of the run `earlier`:
/// the next send waits until the test takes that frame.
async fn full_writer(earlier: RunRef) -> (FrameWriter, QueuedFrames) {
    let (writer, queued) = FrameWriter::without_thread(1);
    writer.send(ChildFrame::CancelFired(earlier)).await;
    assert_eq!(queued.count(), 1, "the queue is full");
    (writer, queued)
}

/// Return once no run is in flight.
async fn until_no_run_in_flight(in_flight: &AtomicUsize) {
    for _ in 0..SEAT_FREE_POLLS {
        match in_flight.load(Ordering::Acquire) {
            0 => return,
            _ => tokio::time::sleep(SEAT_FREE_POLL_INTERVAL).await,
        }
    }
    panic!("the seat was not freed while the end of its run waited to be queued");
}

/// #2296: the seat of a shared async run is free before the end of the run
/// is queued. The parent frees the seat when it reads the end, and may send
/// `stop` or a new run at once; a seat still taken made the child exit with
/// the bad-parent-frame code. The queue is full, so the end waits to be
/// queued while the test reads the count of runs in flight.
#[tokio::test]
async fn an_async_seat_is_free_before_the_end_of_its_run_is_queued() {
    let (earlier, run) = (seat_run(1), seat_run(2));
    let (writer, mut queued) = full_writer(earlier).await;
    let in_flight = Arc::new(AtomicUsize::new(1));
    let cancels: InFlightRuns<()> = InFlightRuns::new();
    let seat_in_flight = Arc::clone(&in_flight);
    let seat = tokio::spawn(async move {
        end_seat_run(&writer, &seat_in_flight, &cancels, seat_end(run)).await;
    });
    until_no_run_in_flight(&in_flight).await;
    assert_eq!(queued.count(), 1, "the end waits behind the full queue");
    assert_eq!(queued.take().await, ChildFrame::CancelFired(earlier));
    assert_eq!(queued.take().await, ChildFrame::SharedResult(seat_end(run)));
    seat.await.expect("the seat task ends");
}

/// #2296: the seat of a shared thread run is free before the end of the run
/// is queued, as for an async seat; the end goes out from the seat thread.
#[tokio::test]
async fn a_thread_seat_is_free_before_the_end_of_its_run_is_queued() {
    let (earlier, run) = (seat_run(3), seat_run(4));
    let (writer, mut queued) = full_writer(earlier).await;
    let in_flight = Arc::new(AtomicUsize::new(1));
    let cancels: InFlightRuns<()> = InFlightRuns::new();
    let seat_in_flight = Arc::clone(&in_flight);
    let seat = std::thread::spawn(move || {
        end_seat_run_blocking(&writer, &seat_in_flight, &cancels, seat_end(run));
    });
    until_no_run_in_flight(&in_flight).await;
    assert_eq!(queued.count(), 1, "the end waits behind the full queue");
    assert_eq!(queued.take().await, ChildFrame::CancelFired(earlier));
    assert_eq!(queued.take().await, ChildFrame::SharedResult(seat_end(run)));
    seat.join().expect("the seat thread ends");
}

#[test]
fn a_blocked_poll_is_reported_once_with_its_run() {
    let epoch = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let watch = PollWatch::without_thread(epoch);
    let run = RunRef {
        dispatch: DispatchNumber::new(3).unwrap(),
        task_id: Uuid::nil(),
    };
    let polls = watch.register(run);
    let poll_started = polls.start_of(0, "app.tasks.spin");
    assert!(watch.blocked_reports().is_empty(), "no poll in progress");
    // A poll that started 1 ms after the epoch, about 60 s ago.
    poll_started.store(1, Ordering::Release);
    let reports = watch.blocked_reports();
    assert_eq!(reports.len(), 1);
    match &reports[0] {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.culprit, LoopCulprit::Run(run));
            assert!(blocked.blocked_micros >= 5_000_000);
            assert_eq!(blocked.location.as_str(), "app.tasks.spin");
        }
        other => panic!("expected a loop report, got {other:?}"),
    }
    assert!(watch.blocked_reports().is_empty(), "reported once");
}

/// The container of the worker was paused for 60 s while a body was in a
/// poll. The first pass after the pause comes before the poll ends: no code
/// ran in the pause, so the body did not block. A poll that goes on is
/// reported one limit after that pass.
#[test]
fn a_poll_that_a_pause_of_the_process_interrupted_is_not_blocked() {
    const LIMIT_MS: u64 = 5_000;
    let epoch = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let watch = PollWatch::without_thread(epoch);
    let run = RunRef {
        dispatch: DispatchNumber::new(3).unwrap(),
        task_id: Uuid::nil(),
    };
    let polls = watch.register(run);
    // The poll started 200 ms after the epoch, and the last pass was 250 ms
    // after it.
    polls
        .start_of(0, "app.tasks.fetch")
        .store(200, Ordering::Release);
    let mut passes = WatchPasses::starting_at(250);

    let reports = watch.reports_of_pass(&mut passes);
    assert!(reports.is_empty(), "no code ran in the pause: {reports:?}");

    let after_pause = passes.count_from(millis_after(epoch));
    let just_under = after_pause + LIMIT_MS - 1;
    assert!(watch
        .reports_counted_from(after_pause, just_under, LOOP_BLOCK_LIMIT)
        .is_empty());
    let reports = watch.reports_counted_from(after_pause, just_under + 1, LOOP_BLOCK_LIMIT);
    match reports.as_slice() {
        [ChildFrame::LoopBlocked(blocked)] => {
            assert_eq!(blocked.culprit, LoopCulprit::Run(run));
            assert_eq!(blocked.blocked_micros, LIMIT_MS * 1_000);
        }
        other => panic!("expected one loop report, got {other:?}"),
    }
}

/// The milliseconds from `epoch` to now.
fn millis_after(epoch: Instant) -> u64 {
    u64::try_from(epoch.elapsed().as_millis()).unwrap()
}

/// A poll of the body of a wake-up that holds its thread past the limit is
/// reported once, as `loop_blocked`, with the location of a wake-up body and
/// the wake-up (its dispatch number and its workflow run) as the culprit. The body
/// leaves the watch when it ends, so a later read reports nothing.
#[test]
fn a_blocked_poll_of_a_wake_up_body_is_reported_once_with_its_wake_up() {
    use perennial_core_durable::host::running_body::wake_up_host::{
        TimedBodies, WakeUpBodyDecision,
    };
    const HELD: Duration = Duration::from_millis(600);
    const LIMIT: Duration = Duration::from_millis(100);
    let watch = PollWatch::without_thread(Instant::now());
    let dispatch = DispatchNumber::new(9).unwrap();
    let workflow_run_id = Uuid::from_u128(9);
    let body = watch.timed(
        dispatch,
        workflow_run_id,
        Box::pin(async {
            std::thread::sleep(HELD);
            WakeUpBodyDecision::Yield { steps_recorded: 0 }
        }),
    );
    let polling = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime")
            .block_on(body)
    });
    std::thread::sleep(HELD / 3);
    let reports = watch.blocked_reports_after(LIMIT);
    assert_eq!(reports.len(), 1, "{reports:?}");
    match &reports[0] {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(
                blocked.culprit,
                LoopCulprit::WakeUp {
                    dispatch,
                    workflow_run_id
                }
            );
            assert_eq!(blocked.location.as_str(), "wake_up_body");
        }
        other => panic!("expected a loop report, got {other:?}"),
    }
    assert!(
        watch.blocked_reports_after(LIMIT).is_empty(),
        "reported once"
    );
    let decision = polling.join().expect("the body ends");
    assert_eq!(decision, WakeUpBodyDecision::Yield { steps_recorded: 0 });
    assert!(
        watch.blocked_reports_after(Duration::ZERO).is_empty(),
        "the body left the watch"
    );
}

/// #875 (Python: the loop watchdog names the run of the mark that the
/// blocking code carries): a poll of work that a body started with
/// `spawn_in_run` is timed under the body's run. Its block is reported with
/// that run as the culprit and the work's name as the location, while the
/// body waits; the run is reported once.
#[test]
fn a_blocked_poll_of_work_of_a_run_is_reported_with_its_run() {
    let epoch = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let watch = PollWatch::without_thread(epoch);
    let run = RunRef {
        dispatch: DispatchNumber::new(4).unwrap(),
        task_id: Uuid::from_u128(4),
    };
    let polls = watch.register(run);
    let body_started = polls.start_of(0, "app.tasks.fetch");
    let work_started = polls.start_of(1, "fetch.page");
    let later_work_started = polls.start_of(2, "fetch.other_page");
    assert!(watch.blocked_reports().is_empty(), "no poll in progress");
    // The body waits for its work. The work's poll started 1 ms after the
    // epoch, about 60 s ago; another piece of work polls on another thread
    // and started 30 s after the epoch.
    assert_eq!(body_started.load(Ordering::Acquire), 0);
    work_started.store(1, Ordering::Release);
    later_work_started.store(30_001, Ordering::Release);
    let reports = watch.blocked_reports();
    assert_eq!(reports.len(), 1);
    match &reports[0] {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.culprit, LoopCulprit::Run(run));
            assert!(blocked.blocked_micros >= 59_000_000);
            assert_eq!(blocked.location.as_str(), "fetch.page");
        }
        other => panic!("expected a loop report, got {other:?}"),
    }
    assert!(watch.blocked_reports().is_empty(), "reported once");
}

/// The frame of a blocked host loop names the run of the held task while
/// that run is in flight; a held task with no run in flight, and samples
/// that named no run, give no named culprit.
#[test]
fn a_host_loop_frame_names_the_run_in_flight_of_the_held_task() {
    let watch = PollWatch::without_thread(Instant::now());
    let run = RunRef {
        dispatch: DispatchNumber::new(5).unwrap(),
        task_id: Uuid::from_u128(5),
    };
    let _polls = watch.register(run);
    let culprit_of = |culprit: HostCulprit| match watch.host_loop_frame(5_000, culprit, None) {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.blocked_micros, 5_000_000);
            assert_eq!(
                blocked.location.as_str(),
                "the event loop of the host program"
            );
            blocked.culprit
        }
        other => panic!("expected a loop report, got {other:?}"),
    };
    assert_eq!(
        culprit_of(HostCulprit::Run(run.task_id)),
        LoopCulprit::Run(run)
    );
    assert_eq!(
        culprit_of(HostCulprit::Run(Uuid::from_u128(6))),
        LoopCulprit::Unknown
    );
    assert_eq!(culprit_of(HostCulprit::Unknown), LoopCulprit::Unknown);
    let line = "app/tasks.py:12 in fetch";
    match watch.host_loop_frame(5_000, HostCulprit::Unknown, Some(line)) {
        ChildFrame::LoopBlocked(blocked) => assert_eq!(blocked.location.as_str(), line),
        other => panic!("expected a loop report, got {other:?}"),
    }
}

/// The frame of a blocked host loop names the held wake-up, with its dispatch
/// number, while its body is in flight; not before, not after, and not for
/// another workflow run or for a task run with the same id.
#[test]
fn a_host_loop_frame_names_the_wake_up_in_flight_of_the_held_workflow_run() {
    use perennial_core_durable::host::running_body::wake_up_host::{
        TimedBodies, WakeUpBodyDecision,
    };
    let watch = PollWatch::without_thread(Instant::now());
    let dispatch = DispatchNumber::new(6).unwrap();
    let workflow_run_id = Uuid::from_u128(6);
    let culprit_of = |culprit: HostCulprit| match watch.host_loop_frame(5_000, culprit, None) {
        ChildFrame::LoopBlocked(blocked) => blocked.culprit,
        other => panic!("expected a loop report, got {other:?}"),
    };
    let held = HostCulprit::WakeUp(workflow_run_id);
    assert_eq!(culprit_of(held), LoopCulprit::Unknown, "not in flight yet");
    let body = watch.timed(
        dispatch,
        workflow_run_id,
        Box::pin(std::future::pending::<WakeUpBodyDecision>()),
    );
    assert_eq!(
        culprit_of(held),
        LoopCulprit::WakeUp {
            dispatch,
            workflow_run_id,
        }
    );
    assert_eq!(
        culprit_of(HostCulprit::WakeUp(Uuid::from_u128(7))),
        LoopCulprit::Unknown
    );
    assert_eq!(
        culprit_of(HostCulprit::Run(workflow_run_id)),
        LoopCulprit::Unknown
    );
    drop(body);
    assert_eq!(culprit_of(held), LoopCulprit::Unknown, "ended");
}

/// The watch of the main thread of a shared thread child: a host loop that
/// stops turning gives one `loop_blocked` frame after the block limit, with
/// no named culprit (the main thread holds no run), and no second frame.
#[tokio::test]
async fn the_main_thread_watch_reports_a_host_loop_that_stops_turning() {
    let (writer, mut queued) = FrameWriter::without_thread(16);
    let host = Arc::new(HostLoop::new());
    let started = Instant::now();
    let _watch = PollWatch::start(writer, HostLoopWatched::Watched(Arc::clone(&host)))
        .expect("the watch thread starts");
    let frame = tokio::time::timeout(Duration::from_secs(10), queued.take())
        .await
        .expect("one frame within 10 s");
    assert!(started.elapsed() >= LOOP_BLOCK_LIMIT);
    match frame {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.culprit, LoopCulprit::Unknown);
            assert!(
                blocked.blocked_micros >= 5_000_000,
                "{}",
                blocked.blocked_micros
            );
        }
        other => panic!("expected a loop report, got {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(queued.count(), 0, "one report for the block");
}

#[test]
fn a_blocking_read_takes_one_frame_and_names_the_eof() {
    let bytes = encode_parent_frame(&ParentFrame::Stop).unwrap().to_bytes();
    let mut reader = FrameReader::new();
    let mut stream: &[u8] = &bytes;
    let raw = read_frame(&mut stream, &mut reader).unwrap();
    assert_eq!(raw.meta, br#"{"kind":"stop"}"#);
    assert!(raw.body.is_empty());
    assert!(matches!(
        read_frame(&mut stream, &mut reader),
        Err(ReadEnd::Eof)
    ));
}

/// A parent that closes in the middle of a frame ends the read as the end
/// of the stream, at every cut of the frame: in the header, in the metadata
/// and in the body.
#[test]
fn a_parent_gone_in_the_middle_of_a_frame_is_the_end_of_the_stream() {
    let bytes = encode_parent_frame(&ParentFrame::Stop).unwrap().to_bytes();
    for cut in [1, 11, 12, bytes.len() - 1] {
        let mut reader = FrameReader::new();
        let mut stream: &[u8] = &bytes[..cut];
        assert!(
            matches!(read_frame(&mut stream, &mut reader), Err(ReadEnd::Eof)),
            "a frame cut after {cut} bytes"
        );
    }
}

/// After a body returned with work left, the child ends that work (the task's
/// grace and the cancel rounds) well inside the parent's backstop.
#[test]
fn the_parent_waits_past_the_end_of_left_work() {
    let rounds =
        super::run_work::CANCEL_ROUND_INTERVAL * (1 + super::run_work::EXTRA_CANCEL_ROUNDS);
    for micros in [
        perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
        3_000_000,
        5_000_000,
    ] {
        let grace = crate::worker::executor::protocol::CancelGraceMicros::new(micros).unwrap();
        let child_end = Duration::from_micros(micros) + rounds;
        let backstop = crate::worker::executor::slots::isolated::isolated_leftover_backstop(grace);
        assert!(
            backstop > child_end,
            "grace={micros}: {backstop:?} <= {child_end:?}"
        );
    }
}

/// Set only in the process that [`child_exit_code`] starts; names the case.
const CHILD_EXIT_PROBE_ENV: &str = "PERENNIAL_TEST_CHILD_EXIT_PROBE";
/// Set beside it for a process in which a body of a run began.
const CHILD_EXIT_PROBE_BODY_BEGAN_ENV: &str = "PERENNIAL_TEST_CHILD_EXIT_PROBE_BODY_BEGAN";
const CHILD_EXIT_PROBE_TEST: &str = "worker::executor::child_host::tests::child_exit_probe";
/// The longest run of a child exit probe.
const CHILD_EXIT_PROBE_WAIT: Duration = Duration::from_secs(20);

/// The body of the child exit probe: a body thread that is blocked, and
/// the one thread of a child whose exit is immediate that the case tests.
/// The cases `eof` and `bad-frame` start the control thread only, and end
/// the parent's side or write a bad frame. The case `write-fails` starts the
/// writer thread only, ends the parent's side, and queues a frame: no
/// control thread reads the end, so only a writer that ends the process at
/// the failed write gives the code. In the case `bad-frame-then-a-body` the serve loop
/// ends at a bad frame, and a body of a run begins before the process exits. Without the
/// variable this test returns at once.
#[test]
fn child_exit_probe() {
    let Some(case) = std::env::var_os(CHILD_EXIT_PROBE_ENV) else {
        return;
    };
    if std::env::var_os(CHILD_EXIT_PROBE_BODY_BEGAN_ENV).is_some() {
        note_a_body_began();
    }
    let exit = ProcessExit::Immediate(ExitDrain::OutputOnly);
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().expect("a socket pair");
    let _blocked_body = std::thread::spawn(|| std::thread::sleep(Duration::from_secs(600)));
    let start_control = |socket| {
        start_control_thread(
            socket,
            FrameReader::new(),
            4,
            exit.clone(),
            super::link::LeaseIntake::HandOnAll,
            super::relay::ReplyIntake::NotServed,
        )
        .expect("the control thread starts")
    };
    match case.to_str() {
        Some("eof") => {
            let _frames = start_control(ours);
            drop(theirs);
        }
        Some("bad-frame") => {
            use std::io::Write;
            let _frames = start_control(ours);
            let mut parent = &theirs;
            parent
                .write_all(&[0xff; 64])
                .expect("the parent side writes");
        }
        Some("write-fails") => {
            let writer =
                FrameWriter::start(ours, 4, exit.clone()).expect("the writer thread starts");
            drop(theirs);
            writer.send_blocking(ChildFrame::CancelFired(RunRef {
                dispatch: DispatchNumber::new(1).unwrap(),
                task_id: Uuid::nil(),
            }));
        }
        Some("bad-frame-then-a-body") => {
            // A stop frame that comes while a run is in flight.
            let end = stop_end(&AtomicUsize::new(1));
            note_a_body_began();
            std::process::exit(exit_of_serve(end).exit_code());
        }
        other => panic!("unknown probe case {other:?}"),
    }
    std::thread::sleep(CHILD_EXIT_PROBE_WAIT);
    panic!("the child did not end the process");
}

/// The exit code of the child exit probe for `case`, in a process in which
/// `body` says whether a body of a run began.
fn child_exit_code(case: &str, body: BodyInProcess) -> Option<i32> {
    let body_began = match body {
        BodyInProcess::OneBegan => Some((CHILD_EXIT_PROBE_BODY_BEGAN_ENV, "1")),
        BodyInProcess::NoneBegan => None,
    };
    std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            CHILD_EXIT_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_EXIT_PROBE_ENV, case)
        .envs(body_began)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("the probe process runs")
        .code()
}

/// A child whose exit is immediate: at the end of its parent (EOF on the
/// control thread) it exits 71 while a body thread is blocked.
#[test]
fn an_immediate_child_exit_gives_its_code_while_a_body_thread_is_blocked() {
    assert_eq!(
        child_exit_code("eof", BodyInProcess::OneBegan),
        Some(PARENT_GONE_EXIT_CODE)
    );
    assert_eq!(PARENT_GONE_EXIT_CODE, 71);
}

/// A bad parent frame ends the child through its immediate exit: with the
/// bad-frame code after a body began in the child, and before that with the
/// code that blames no run.
#[test]
fn an_immediate_child_exit_at_a_bad_parent_frame_gives_the_bad_frame_code() {
    assert_eq!(
        child_exit_code("bad-frame", BodyInProcess::OneBegan),
        Some(BAD_PARENT_FRAME_EXIT_CODE)
    );
    assert_eq!(
        child_exit_code("bad-frame", BodyInProcess::NoneBegan),
        Some(DEFECT_BEFORE_ANY_BODY_EXIT_CODE)
    );
}

/// The bodies on the other seats go on while the child ends at a bad frame. One that
/// begins then did not cause the defect, and the code blames no run.
#[test]
fn a_body_that_begins_after_the_bad_frame_does_not_change_the_code() {
    assert_eq!(
        child_exit_code("bad-frame-then-a-body", BodyInProcess::NoneBegan),
        Some(DEFECT_BEFORE_ANY_BODY_EXIT_CODE)
    );
    assert_eq!(
        child_exit_code("bad-frame-then-a-body", BodyInProcess::OneBegan),
        Some(BAD_PARENT_FRAME_EXIT_CODE)
    );
}

/// A frame that the writer thread cannot write (the parent is gone) ends
/// the child through its immediate exit with 71. The probe starts no control
/// thread, so a writer that does not end the process at the failed write
/// leaves the probe to its own panic (code 101), and this test fails.
#[test]
fn an_immediate_child_exit_at_a_failed_write_gives_71() {
    assert_eq!(
        child_exit_code("write-fails", BodyInProcess::OneBegan),
        Some(PARENT_GONE_EXIT_CODE)
    );
}
