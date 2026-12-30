//! `CompiledOnce` behaves as the future that it holds. CI runs these tests under Miri too.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use super::{compiled_once, CompiledOnce};
use crate::model_test_support::allocator::alloc_count_of_this_thread;

/// Is pending as many times as its number says, then ready.
struct Pends(u32);

impl Future for Pends {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        match self.0.checked_sub(1) {
            Some(left) => {
                self.0 = left;
                context.waker().wake_by_ref();
                Poll::Pending
            }
            None => Poll::Ready(()),
        }
    }
}

/// Notes its name when it is dropped.
struct NotesItsDrop {
    name: &'static str,
    dropped: Rc<RefCell<Vec<&'static str>>>,
}

impl Drop for NotesItsDrop {
    fn drop(&mut self) {
        self.dropped.borrow_mut().push(self.name);
    }
}

/// The names of the dropped values, in order.
#[derive(Clone, Default)]
struct Drops(Rc<RefCell<Vec<&'static str>>>);

impl Drops {
    fn value(&self, name: &'static str) -> NotesItsDrop {
        NotesItsDrop {
            name,
            dropped: Rc::clone(&self.0),
        }
    }

    fn seen(&self) -> Vec<&'static str> {
        self.0.borrow().clone()
    }
}

/// One poll with a waker that does nothing.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// Polls `future` until it is ready.
///
/// # Panics
///
/// When it is still pending after 10 polls: no body here waits more often.
fn run<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    for _ in 0..10 {
        if let Poll::Ready(answer) = poll_once(future.as_mut()) {
            return answer;
        }
    }
    panic!("the future is still pending after 10 polls")
}

/// Waits once between two values, and holds the first over the wait.
async fn body_with_two_values(argument: NotesItsDrop, drops: Drops) -> u32 {
    let _before = drops.value("before the wait");
    Pends(1).await;
    let _after = drops.value("after the wait");
    drop(argument);
    7
}

#[test]
fn it_gives_the_answer_of_a_body_that_waits() {
    let answer = run(CompiledOnce::new(async {
        Pends(2).await;
        "answer"
    }));
    assert_eq!(answer, "answer");
}

#[test]
fn a_value_that_is_never_polled_drops_what_it_captured_once() {
    let drops = Drops::default();
    drop(CompiledOnce::new(body_with_two_values(
        drops.value("argument"),
        drops.clone(),
    )));
    assert_eq!(drops.seen(), ["argument"]);
}

#[test]
fn a_cancel_at_a_wait_drops_each_value_once() {
    let drops = Drops::default();
    {
        let mut future = pin!(CompiledOnce::new(body_with_two_values(
            drops.value("argument"),
            drops.clone(),
        )));
        assert!(poll_once(future.as_mut()).is_pending());
        assert_eq!(drops.seen(), Vec::<&str>::new());
    }
    let mut seen = drops.seen();
    seen.sort_unstable();
    assert_eq!(seen, ["argument", "before the wait"]);
}

#[test]
fn a_body_that_ended_drops_nothing_a_second_time() {
    let drops = Drops::default();
    let answer = run(CompiledOnce::new(body_with_two_values(
        drops.value("argument"),
        drops.clone(),
    )));
    assert_eq!(answer, 7);
    assert_eq!(
        drops.seen(),
        ["argument", "after the wait", "before the wait"]
    );
}

#[test]
fn a_panic_in_the_body_reaches_the_caller_and_drops_each_value_once() {
    let drops = Drops::default();
    let held = drops.value("held");
    let ended = catch_unwind(AssertUnwindSafe(|| {
        run(CompiledOnce::new(async move {
            let _held = held;
            Pends(1).await;
            panic!("the body fails");
        }));
    }));
    assert!(ended.is_err());
    assert_eq!(drops.seen(), ["held"]);
}

/// Panics when it is dropped.
struct PanicsAtItsDrop;

impl Drop for PanicsAtItsDrop {
    fn drop(&mut self) {
        panic!("the drop fails");
    }
}

#[test]
fn a_panic_in_a_drop_at_a_cancel_reaches_the_caller_and_drops_the_rest_once() {
    let drops = Drops::default();
    let held = drops.value("held");
    let ended = catch_unwind(AssertUnwindSafe(|| {
        let mut future = pin!(CompiledOnce::new(async move {
            let _held = held;
            let _fails = PanicsAtItsDrop;
            Pends(1).await;
        }));
        assert!(poll_once(future.as_mut()).is_pending());
    }));
    assert!(ended.is_err());
    assert_eq!(drops.seen(), ["held"]);
}

#[test]
fn a_move_before_the_first_poll_leaves_a_body_that_borrows_its_own_value_right() {
    let made = CompiledOnce::new(async {
        let words = [String::from("first"), String::from("second")];
        let borrowed = &words[1];
        Pends(1).await;
        borrowed.len()
    });
    let moved = Box::new(made);
    assert_eq!(run(*moved), "second".len());
}

/// Counts its wakes.
struct CountsWakes(AtomicU32);

impl Wake for CountsWakes {
    fn wake(self: Arc<Self>) {
        let _before = self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn the_waker_of_the_caller_reaches_the_body() {
    let wakes = Arc::new(CountsWakes(AtomicU32::new(0)));
    let waker = Waker::from(Arc::clone(&wakes));
    let mut future = pin!(CompiledOnce::new(Pends(2)));
    let mut context = Context::from_waker(&waker);
    assert!(future.as_mut().poll(&mut context).is_pending());
    assert!(future.as_mut().poll(&mut context).is_pending());
    assert!(future.as_mut().poll(&mut context).is_ready());
    assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
}

/// A value whose address is a multiple of 64.
#[repr(align(64))]
struct Aligned([u8; 64]);

#[test]
fn a_value_with_a_large_alignment_stands_at_its_alignment() {
    let answer = run(CompiledOnce::new(async {
        let value = Aligned([3; 64]);
        let place = Cell::new(std::ptr::from_ref(&value).addr());
        Pends(1).await;
        (place.get() % 64, value.0[63])
    }));
    assert_eq!(answer, (0, 3));
}

/// Compiles only for a `Send` value.
fn is_send<T: Send>(_value: &T) {}

#[test]
fn it_is_send_when_its_future_is() {
    let future = CompiledOnce::new(async {
        let held = String::from("held");
        Pends(1).await;
        held
    });
    is_send(&future);
    assert_eq!(run(future), "held");
}

#[test]
fn it_allocates_nothing() {
    let before = alloc_count_of_this_thread();
    let answer = run(CompiledOnce::new(async {
        Pends(1).await;
        9
    }));
    let allocations = alloc_count_of_this_thread() - before;
    assert_eq!((answer, allocations), (9, 0));
}

/// Holds a text, and gives parts of it.
struct Words(String);

impl Words {
    /// The text after `skipped` bytes, after one wait.
    #[compiled_once]
    async fn after(&self, mut skipped: usize) -> &str {
        Pends(1).await;
        skipped += 1;
        &self.0[skipped - 1..]
    }

    #[compiled_once]
    async fn into_length(self) -> usize {
        self.0.len()
    }
}

#[compiled_once]
async fn append(words: &mut Words, more: &str) {
    Pends(1).await;
    words.0.push_str(more);
}

#[test]
fn the_attribute_keeps_the_borrows_and_the_answer_of_a_function() {
    let mut words = Words(String::from("one"));
    run(append(&mut words, " two"));
    assert_eq!(run(words.after(4)), "two");
    assert_eq!(run(words.into_length()), 7);
}
