//! The seat filler: it begins the attempts that the worker claimed ahead of its
//! free places, as soon as a place is free.
//!
//! A place is free when its child gave the end of its run. The write of that end
//! runs beside the next run and not before it, so the time of a write is no time
//! of a place. The filler runs beside the claim loop too: a claim that waits for
//! the database holds no place back.
//!
//! The rules of a begin are the ones of the claim loop: the claim gate is open,
//! the oldest attempts of a mode go first, and each begun attempt goes to its
//! pool. The two owners share the places by [`super::seat_places`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Instant;

use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use super::claimed_ahead::TakenAhead;
use super::seat_places::PlacesHeld;
use super::serve::{begin_taken, BegunAhead, Serving};
use crate::worker::held_ends::ClaimGate;

/// The begins that run at once. Engine tuning: with one, the places that get free
/// during a begin wait for its commit; with more, a begin holds fewer attempts
/// and the database commits more often. The end batches of the worker run as many
/// at once. With 8 isolated children and empty bodies, 4 gave as many runs per
/// second as 2 and 9 percent more server CPU per run. Any value begins each
/// attempt once.
const BEGINS_AT_ONCE: usize = 2;

/// The begins in flight. A begin that committed must reach its child, so a begin
/// is never aborted: when the filler ends in a panic, its begins run on.
struct Begins(JoinSet<BegunAhead>);

impl Drop for Begins {
    fn drop(&mut self) {
        self.0.detach_all();
    }
}

/// Whether the filler looks for attempts to begin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Look {
    Now,
    /// The last begin got no reply. The same attempts would be sent again at once,
    /// so the filler waits for the next place, end or claim. The claim loop sends
    /// them again too, at the latest at its next poll.
    AfterTheNextWake,
}

/// Begins the buffered attempts of `serving` into free places until `stop`, then
/// waits for its begins. Each open place also wakes the claim loop, which can have
/// due work for it that is not claimed yet.
pub(super) async fn fill_seats(serving: &Serving, stop: &CancellationToken) {
    let board = serving.children.board();
    let mut begins = Begins(JoinSet::new());
    let mut look = Look::Now;
    while !stop.is_cancelled() {
        while look == Look::Now && begins.0.len() < BEGINS_AT_ONCE {
            let Some((taken, places)) = take_next(serving) else {
                break;
            };
            serving.freed.room_opened();
            let (begin_serving, begin_stop) = (serving.clone(), stop.clone());
            let _task = begins.0.spawn(Box::pin(async move {
                begin_taken(&begin_serving, taken, places, &begin_stop).await
            }));
        }
        look = tokio::select! {
            () = stop.cancelled() => Look::AfterTheNextWake,
            () = serving.freed.filler_rung() => Look::Now,
            () = board.place_open() => {
                serving.freed.room_opened();
                Look::Now
            }
            Some(ended) = begins.0.join_next(), if !begins.0.is_empty() => after_begin(ended),
        };
    }
    while let Some(ended) = begins.0.join_next().await {
        let _look: Look = after_begin(ended);
    }
}

/// What the filler does after a begin. A panic of the begin goes on here, so the
/// supervision sees it.
fn after_begin(ended: Result<BegunAhead, JoinError>) -> Look {
    match ended {
        Ok(BegunAhead { unanswered: 0, .. }) => Look::Now,
        Ok(BegunAhead {
            unanswered: 1.., ..
        }) => Look::AfterTheNextWake,
        Err(ended) => match ended.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(cancelled) => {
                unreachable!(
                    "a begin of the seat filler is never aborted, yet it ended as {cancelled}"
                )
            }
        },
    }
}

/// The buffered attempts that free places take now, with their places; none when
/// the claim gate is closed or no attempt can begin. A worker whose isolated child
/// starts on demand counts one place for two modes, which the claim loop alone
/// keeps in order.
fn take_next(serving: &Serving) -> Option<(TakenAhead, PlacesHeld)> {
    if serving.claim_plan.starts_isolated_on_demand()
        || serving.held_ends.claim_gate() != ClaimGate::Open
    {
        return None;
    }
    let (taken, places) = serving.places.hold_for_attempts(
        || serving.children.free_capacity(),
        |free| {
            let taken = serving.ahead.take_for(
                free,
                serving.claim_plan,
                Instant::now(),
                serving.coordinator.max_claim_renew_age(),
            );
            let used = taken.places(serving.claim_plan);
            (taken, used)
        },
    );
    (!taken.is_empty()).then_some((taken, places))
}
