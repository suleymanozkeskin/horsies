//! The bound of a host callback: the wait, the gate and the defect.

use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::{Duration, Instant};

use super::*;
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
};
use perennial_core_model::refusal::{DefectCause, PerennialDefect};

const SHORT_BOUND: Duration = Duration::from_millis(150);

fn gate_of(permits: usize) -> Arc<HostCallbackGate> {
    HostCallbackGate::new(NonZeroUsize::new(permits).expect("a test gate has permits"))
}

/// The bound is 15 s: above the 10 s that the loop watch of a child needs.
#[test]
fn the_host_callback_bound_is_fifteen_seconds() {
    assert_eq!(HOST_CALLBACK_BOUND, Duration::from_secs(15));
}

/// A host that answers inside the bound gives its answer, and the permit is
/// free again afterwards.
#[test]
fn a_host_answer_inside_the_bound_is_returned_and_the_permit_is_freed() {
    let gate = gate_of(2);
    let answered = run_bounded_host_callback(&gate, HOST_CALLBACK_BOUND, |reply| {
        std::thread::spawn(move || reply.answer(41_u32 + 1));
    });
    assert_eq!(answered, Ok(42));
    assert_eq!(gate.free_permits(), 2);
}

/// A host that answers after the bound is a timeout, and the late answer
/// is dropped without a fault.
#[test]
fn a_host_that_answers_after_the_bound_is_a_timeout() {
    let gate = gate_of(1);
    let started = Instant::now();
    let answered = run_bounded_host_callback(&gate, SHORT_BOUND, |reply| {
        std::thread::spawn(move || {
            std::thread::sleep(SHORT_BOUND * 3);
            reply.answer(1_u32);
        });
    });
    assert_eq!(
        answered,
        Err(HostCallbackFailure::TimedOut(
            HostCallbackTimedOut::NoAnswer(SHORT_BOUND)
        ))
    );
    assert!(
        started.elapsed() < SHORT_BOUND * 3,
        "the wait ended at the bound"
    );
    assert_eq!(gate.free_permits(), 1);
}

/// A host that drops its reply sender is a different cause from a timeout.
#[test]
fn a_host_that_drops_its_reply_is_not_a_timeout() {
    let gate = gate_of(1);
    let answered: Result<u32, _> = run_bounded_host_callback(&gate, HOST_CALLBACK_BOUND, drop);
    assert_eq!(
        answered,
        Err(HostCallbackFailure::Dropped(HostCallbackDropped))
    );
}

/// With every permit held, the next callback waits for a permit within its
/// own bound, and it is not posted to the host.
#[test]
fn a_callback_with_no_free_permit_times_out_without_reaching_the_host() {
    let gate = gate_of(1);
    let holder = Arc::clone(&gate);
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let holding = std::thread::spawn(move || {
        let _ = run_bounded_host_callback::<u32>(&holder, SHORT_BOUND * 4, |reply| {
            held_tx.send(()).expect("the test waits for the signal");
            std::thread::sleep(SHORT_BOUND * 3);
            drop(reply);
        });
    });
    held_rx.recv().expect("the first callback holds the permit");
    let mut posted = false;
    let second: Result<u32, _> = run_bounded_host_callback(&gate, SHORT_BOUND, |reply| {
        posted = true;
        drop(reply);
    });
    assert_eq!(
        second,
        Err(HostCallbackFailure::TimedOut(
            HostCallbackTimedOut::NoPermit(SHORT_BOUND)
        ))
    );
    assert!(!posted, "a callback with no permit never reaches the host");
    holding.join().expect("the holder thread ends");
    assert_eq!(gate.free_permits(), 1);
}

/// The gate keeps one runtime thread free.
#[test]
fn a_gate_has_one_permit_less_than_the_runtime_threads_and_at_least_one() {
    let threads = |n: usize| NonZeroUsize::new(n).expect("a runtime has threads");
    assert_eq!(
        HostCallbackGate::for_worker_threads(threads(1)).free_permits(),
        1
    );
    assert_eq!(
        HostCallbackGate::for_worker_threads(threads(2)).free_permits(),
        1
    );
    assert_eq!(
        HostCallbackGate::for_worker_threads(threads(8)).free_permits(),
        7
    );
}

/// The wait runs on a multi-thread runtime inside `block_in_place`, and on a
/// current-thread runtime as a plain wait: both answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wait_answers_on_a_multi_thread_runtime() {
    let gate = gate_of(1);
    let answered = run_bounded_host_callback(&gate, HOST_CALLBACK_BOUND, |reply| {
        std::thread::spawn(move || reply.answer("host"));
    });
    assert_eq!(answered, Ok("host"));
}

#[tokio::test]
async fn the_wait_answers_on_a_current_thread_runtime() {
    let gate = gate_of(1);
    let answered = run_bounded_host_callback(&gate, HOST_CALLBACK_BOUND, |reply| {
        std::thread::spawn(move || reply.answer("host"));
    });
    assert_eq!(answered, Ok("host"));
}

/// A codec whose host never answers: its encode raises the defect after the
/// bound.
struct SilentHostCodec {
    gate: Arc<HostCallbackGate>,
}

impl ValueCodec for SilentHostCodec {
    fn encode(&self, _data: &[u8], _context: &CodecContext) -> Vec<u8> {
        let waited: Result<Vec<u8>, _> =
            run_bounded_host_callback(&self.gate, SHORT_BOUND, |reply| {
                std::thread::spawn(move || {
                    std::thread::sleep(SHORT_BOUND * 4);
                    reply.answer(Vec::new());
                });
            });
        match waited {
            Ok(bytes) => bytes,
            Err(HostCallbackFailure::TimedOut(timed_out)) => timed_out.defect().raise(),
            Err(HostCallbackFailure::Dropped(dropped)) => panic!("{dropped}"),
        }
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

fn codec_context() -> CodecContext {
    CodecContext::new(CodecRole::Input, CodecRoot::task_run(uuid::Uuid::nil()))
}

/// The value codec boundary does not turn the defect into a refusal of the
/// codec: it goes on unwinding as the defect.
#[test]
fn the_defect_of_a_timed_out_callback_passes_the_value_codec_boundary() {
    let codec = SilentHostCodec { gate: gate_of(1) };
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        encode_stored_bytes(Some(&codec), b"1", &codec_context(), None)
    }));
    let payload = unwound.expect_err("the encode unwinds");
    let defect = payload
        .downcast::<PerennialDefect>()
        .expect("the payload is the defect");
    assert_eq!(defect.cause, DefectCause::HostCallbackTimedOut);
}

/// In a worker parent a codec call runs inside a supervised service loop: the
/// supervisor sees the panic of the loop, with the cause of the defect in its
/// text, and stops the worker by its existing rule.
#[tokio::test]
async fn a_service_loop_that_meets_the_defect_ends_as_panicked_with_the_cause() {
    let codec = SilentHostCodec { gate: gate_of(1) };
    let service_loop =
        caught(async move { encode_stored_bytes(Some(&codec), b"1", &codec_context(), None) });
    let Panicked(text) = service_loop.await.expect_err("the loop panics");
    assert!(text.contains("did not return within its bound"), "{text}");
}
