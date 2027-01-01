//! The worker-thread seats of this child, as the core counts them.
//!
//! JavaScript owns the threads (`seat_pool.ts`). This module holds the count of
//! the seats that are ready and that no run holds. A run of a thread task takes
//! one of them before its body starts, with one atomic step and no call into
//! JavaScript. Only a run that finds none asks JavaScript to start a seat.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use napi_derive::napi;
use perennial_core::host::{HostSeat, HostSeatRefused, HostSeatStart};
use tokio::sync::oneshot;

use crate::call::callback::{CallbackWait, JsCallback};
use crate::call::guard::sync_call;
use crate::call::thrown::Envelope;

/// The answer of JavaScript to the ask for one more seat.
#[napi(object)]
pub struct NativeSeatStartAnswer {
    /// Why the seat cannot start. Absent: the seat is ready.
    pub refused: Option<String>,
}

/// The call that starts one seat. Its argument is `undefined`.
pub type SeatStarter = JsCallback<(), NativeSeatStartAnswer>;

/// The ready seats that no run holds. One child host runs in a process, so one
/// count serves it.
static FREE_SEATS: AtomicUsize = AtomicUsize::new(0);

/// Takes a ready seat, or gives the start of one more. Effects: the start calls
/// JavaScript when the core polls it for the first time.
pub fn take_seat(starter: &Arc<SeatStarter>) -> HostSeat {
    let taken = FREE_SEATS.fetch_update(Ordering::AcqRel, Ordering::Acquire, |free| {
        free.checked_sub(1)
    });
    match taken {
        Ok(_before) => HostSeat::Ready,
        Err(_none_free) => HostSeat::Starting(start_seat(Arc::clone(starter))),
    }
}

/// Gives the seat of a run back, after its body ended.
pub fn return_seat() {
    let _before = FREE_SEATS.fetch_add(1, Ordering::AcqRel);
}

/// A seat that started and that no run took yet. Its drop makes the seat free,
/// so a seat that becomes ready after its run stopped waiting serves the next
/// run.
struct StartedSeat;

impl StartedSeat {
    /// The run that waited holds the seat from now on.
    fn into_taken(self) {
        std::mem::forget(self);
    }
}

impl Drop for StartedSeat {
    fn drop(&mut self) {
        return_seat();
    }
}

/// Starts one seat in a task of its own: a run that stops waiting does not stop
/// the start.
fn start_seat(starter: Arc<SeatStarter>) -> HostSeatStart {
    Box::pin(async move {
        let (sender, receiver) = oneshot::channel();
        let _start = tokio::spawn(async move {
            // The receiver is gone when the run stopped waiting: the drop of
            // the answer makes the seat free.
            let _run_stopped_waiting = sender.send(asked_seat(&starter).await);
        });
        match receiver.await {
            Ok(Ok(seat)) => {
                seat.into_taken();
                Ok(())
            }
            Ok(Err(refused)) => Err(refused),
            Err(_no_answer) => Err(HostSeatRefused {
                cause: "the start of the seat ended with no answer".to_owned(),
            }),
        }
    })
}

/// The answer of JavaScript to the ask for one seat.
async fn asked_seat(starter: &SeatStarter) -> Result<StartedSeat, HostSeatRefused> {
    match starter.call((), CallbackWait::NoBound).await {
        Ok(NativeSeatStartAnswer { refused: None }) => Ok(StartedSeat),
        Ok(NativeSeatStartAnswer {
            refused: Some(cause),
        }) => Err(HostSeatRefused { cause }),
        Err(failure) => Err(HostSeatRefused {
            cause: format!("the call that starts a seat failed: {failure:?}"),
        }),
    }
}

/// JavaScript lost a ready seat that ran no body. A run that took the seat in
/// the same moment finds no ready thread, and JavaScript starts one for it.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn idle_seat_lost() -> Envelope<()> {
    sync_call("idle_seat_lost", || {
        let _before = FREE_SEATS.fetch_update(Ordering::AcqRel, Ordering::Acquire, |free| {
            free.checked_sub(1)
        });
        Envelope::Value(())
    })
}

/// JavaScript posts a run to a seat of this child: a body begins here. From now
/// on a defect of Perennial ends this child with its own code, and a lone run of
/// a fresh child is blamed; before it, with `DEFECT_BEFORE_ANY_BODY` (86).
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn note_a_body_began() -> Envelope<()> {
    sync_call("note_a_body_began", || {
        perennial_core::frame_protocol::note_a_body_began();
        Envelope::Value(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One test, because the count belongs to the process.
    #[test]
    fn a_seat_that_no_run_takes_after_its_start_is_free_for_the_next_run() {
        let free = || FREE_SEATS.load(Ordering::Acquire);
        assert_eq!(free(), 0);
        // The run waited: the seat is its own, and it is free once the run ended.
        StartedSeat.into_taken();
        assert_eq!(free(), 0);
        return_seat();
        assert_eq!(free(), 1);
        // The run stopped waiting: nobody receives the answer.
        let (sender, receiver) = oneshot::channel();
        drop(receiver);
        drop(sender.send(StartedSeat));
        assert_eq!(free(), 2);
        // JavaScript lost both, and a loss that the count does not hold changes nothing.
        for left in [1, 0, 0] {
            assert!(matches!(idle_seat_lost(), Envelope::Value(())));
            assert_eq!(free(), left);
        }
    }
}
