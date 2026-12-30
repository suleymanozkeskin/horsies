//! The queue between the link thread of a [`super::host_link::HostFrameLink`]
//! and its host: first in, first out, with a bound that the link changes
//! when it reads the init frame (the kind of the child decides it).
//!
//! - The link thread puts each item; it waits while the queue holds its
//!   bound and the host still takes items. While it waits it reads no more
//!   of the socket, so the socket holds the parent back.
//! - The host takes items; it waits while the queue is empty and the link
//!   thread still reads.
//! - Each side marks its own end: the link thread when it reads no more,
//!   the host when it drops its link. Neither side then waits for the
//!   other.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Whether the link thread still puts items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Putter {
    Reading,
    Ended,
}

/// Whether the host still takes items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Taker {
    Taking,
    Gone,
}

struct QueueState<T> {
    items: VecDeque<T>,
    bound: NonZeroUsize,
    putter: Putter,
    taker: Taker,
}

/// The queue of one link. Safe to share between threads.
pub(super) struct LinkQueue<T> {
    state: Mutex<QueueState<T>>,
    changed: Condvar,
}

/// The host dropped its link: nobody takes the item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TakerGone;

/// What a take gives.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Taken<T> {
    Item(T),
    /// The queue is empty and the link thread puts no more.
    PutterEnded,
}

/// No item came within the bound of [`LinkQueue::take_within`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TakeTimedOut;

impl<T> LinkQueue<T> {
    /// An empty queue that holds at most `bound` items.
    pub(super) fn new(bound: NonZeroUsize) -> Self {
        Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                bound,
                putter: Putter::Reading,
                taker: Taker::Taking,
            }),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, QueueState<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Put `item` at the end, after a wait with no bound while the queue
    /// holds its bound and the host takes items.
    ///
    /// Errors: the host dropped its link; `item` is dropped.
    pub(super) fn put(&self, item: T) -> Result<(), TakerGone> {
        let mut state = self.lock();
        while state.items.len() >= state.bound.get() && state.taker == Taker::Taking {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        match state.taker {
            Taker::Gone => Err(TakerGone),
            Taker::Taking => {
                state.items.push_back(item);
                self.changed.notify_all();
                Ok(())
            }
        }
    }

    /// Hold at most `bound` items from now on. Items already queued stay;
    /// a put waits until the queue is under the new bound.
    pub(super) fn set_bound(&self, bound: NonZeroUsize) {
        self.lock().bound = bound;
        self.changed.notify_all();
    }

    /// The link thread puts no more: a take of an empty queue ends.
    pub(super) fn end_putting(&self) {
        self.lock().putter = Putter::Ended;
        self.changed.notify_all();
    }

    /// The host takes no more: a put ends with [`TakerGone`].
    pub(super) fn end_taking(&self) {
        self.lock().taker = Taker::Gone;
        self.changed.notify_all();
    }

    /// The first item, after a wait with no bound while the queue is empty
    /// and the link thread reads.
    pub(super) fn take(&self) -> Taken<T> {
        let mut state = self.lock();
        loop {
            if let Some(taken) = take_first(&mut state) {
                self.changed.notify_all();
                return taken;
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// [`LinkQueue::take`], bounded by `bound` from the call.
    ///
    /// Errors: no item came within `bound`; the queue is unchanged.
    pub(super) fn take_within(&self, bound: Duration) -> Result<Taken<T>, TakeTimedOut> {
        let deadline = Instant::now() + bound;
        let mut state = self.lock();
        loop {
            if let Some(taken) = take_first(&mut state) {
                self.changed.notify_all();
                return Ok(taken);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(TakeTimedOut);
            }
            state = self
                .changed
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// The items queued now.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn queued(&self) -> usize {
        self.lock().items.len()
    }
}

/// The first item of `state`, or the end of the putter when the queue is
/// empty and it ended; `None` when the host has to wait.
fn take_first<T>(state: &mut QueueState<T>) -> Option<Taken<T>> {
    match (state.items.pop_front(), state.putter) {
        (Some(item), _) => Some(Taken::Item(item)),
        (None, Putter::Ended) => Some(Taken::PutterEnded),
        (None, Putter::Reading) => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;

    use super::*;

    /// A wait that a thread blocked in the queue does not end by itself.
    const BLOCKED_PAUSE: Duration = Duration::from_millis(100);
    /// The longest wait for a thread that the queue lets go.
    const JOIN_WAIT: Duration = Duration::from_secs(10);

    fn bound(items: usize) -> NonZeroUsize {
        NonZeroUsize::new(items).unwrap()
    }

    /// Join `handle` within [`JOIN_WAIT`].
    fn join_within<R: Send + 'static>(handle: thread::JoinHandle<R>) -> R {
        let until = Instant::now() + JOIN_WAIT;
        while !handle.is_finished() {
            assert!(Instant::now() < until, "the thread did not end");
            thread::sleep(Duration::from_millis(5));
        }
        handle.join().expect("the thread does not panic")
    }

    #[test]
    fn items_come_out_in_the_order_they_went_in() {
        let queue = LinkQueue::new(bound(4));
        for item in 1..=3 {
            queue.put(item).unwrap();
        }
        assert_eq!(queue.take(), Taken::Item(1));
        assert_eq!(queue.take(), Taken::Item(2));
        assert_eq!(queue.take(), Taken::Item(3));
    }

    #[test]
    fn a_put_waits_at_the_bound_until_a_take() {
        let queue = Arc::new(LinkQueue::new(bound(1)));
        queue.put(1).unwrap();
        let putter = Arc::clone(&queue);
        let second = thread::spawn(move || putter.put(2));
        thread::sleep(BLOCKED_PAUSE);
        assert!(!second.is_finished(), "the put waits at the bound");
        assert_eq!(queue.queued(), 1);
        assert_eq!(queue.take(), Taken::Item(1));
        assert_eq!(join_within(second), Ok(()));
        assert_eq!(queue.take(), Taken::Item(2));
    }

    #[test]
    fn a_lower_bound_holds_the_next_put_and_a_higher_one_lets_it_go() {
        let queue = Arc::new(LinkQueue::new(bound(8)));
        queue.put(1).unwrap();
        queue.put(2).unwrap();
        queue.set_bound(bound(1));
        let putter = Arc::clone(&queue);
        let third = thread::spawn(move || putter.put(3));
        thread::sleep(BLOCKED_PAUSE);
        assert!(!third.is_finished(), "the put waits at the lower bound");
        queue.set_bound(bound(8));
        assert_eq!(join_within(third), Ok(()));
        assert_eq!(queue.queued(), 3);
    }

    #[test]
    fn a_take_after_the_putter_ended_gives_the_items_then_the_end() {
        let queue = LinkQueue::new(bound(4));
        queue.put(1).unwrap();
        queue.end_putting();
        assert_eq!(queue.take(), Taken::Item(1));
        assert_eq!(queue.take(), Taken::PutterEnded);
        assert_eq!(queue.take_within(JOIN_WAIT), Ok(Taken::PutterEnded));
    }

    #[test]
    fn a_take_waits_for_a_later_put_and_gets_its_item() {
        let queue = Arc::new(LinkQueue::<u8>::new(bound(1)));
        // Nothing is offered: the take does not return an item, it waits out
        // its bound.
        assert_eq!(queue.take_within(BLOCKED_PAUSE), Err(TakeTimedOut));
        let taker = Arc::clone(&queue);
        let take = thread::spawn(move || taker.take_within(JOIN_WAIT));
        queue.put(7).unwrap();
        assert_eq!(join_within(take), Ok(Taken::Item(7)));
    }

    #[test]
    fn the_end_of_the_putter_ends_a_waiting_take() {
        let queue = Arc::new(LinkQueue::<u8>::new(bound(1)));
        let taker = Arc::clone(&queue);
        let take = thread::spawn(move || taker.take());
        thread::sleep(BLOCKED_PAUSE);
        queue.end_putting();
        assert_eq!(join_within(take), Taken::PutterEnded);
    }

    #[test]
    fn the_end_of_the_taker_ends_a_waiting_put_and_refuses_the_next() {
        let queue = Arc::new(LinkQueue::new(bound(1)));
        queue.put(1).unwrap();
        let putter = Arc::clone(&queue);
        let second = thread::spawn(move || putter.put(2));
        thread::sleep(BLOCKED_PAUSE);
        queue.end_taking();
        assert_eq!(join_within(second), Err(TakerGone));
        assert_eq!(queue.put(3), Err(TakerGone));
    }

    #[test]
    fn a_bounded_take_of_an_empty_queue_times_out_and_leaves_it() {
        let queue = LinkQueue::<u8>::new(bound(1));
        let started = Instant::now();
        assert_eq!(queue.take_within(BLOCKED_PAUSE), Err(TakeTimedOut));
        assert!(started.elapsed() >= BLOCKED_PAUSE);
        queue.put(1).unwrap();
        assert_eq!(queue.take_within(BLOCKED_PAUSE), Ok(Taken::Item(1)));
    }
}
