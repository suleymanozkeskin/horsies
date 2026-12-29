//! The global allocator of the library's test binary: the system allocator,
//! with a count of the heap bytes that each thread holds. A test reads the
//! count of its own thread before and after a step to see what the step
//! keeps on the heap; the tests that run on other threads do not move it.
//!
//! An allocation adds its size to the count of the thread that makes it,
//! and a free takes its size off the count of the thread that frees it. A
//! test that reads the count runs its work on its own thread (a tokio
//! runtime of one thread), so the work allocates and frees there.
//!
//! Each thread also keeps the peak of its count since its last
//! [`start_peak_of_this_thread`]: the most bytes that a step held at one
//! time. A realloc counts the new block before it frees the old one: a block
//! that moves is in memory two times while its bytes are copied.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    /// The bytes that this thread allocated and did not free.
    static HELD_BYTES: Cell<isize> = const { Cell::new(0) };
    /// The highest value of [`HELD_BYTES`] since the last
    /// [`start_peak_of_this_thread`] of this thread.
    static PEAK_BYTES: Cell<isize> = const { Cell::new(0) };
    /// The number of heap allocations (`alloc`, `alloc_zeroed`, `realloc`) on this thread.
    static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
}

/// The system allocator, with a count of the bytes that each thread holds.
pub(crate) struct CountingAllocator;

/// The allocator of the library's test binary.
#[global_allocator]
static GLOBAL_ALLOCATOR: CountingAllocator = CountingAllocator;

/// The heap bytes that the calling thread allocated and did not free.
pub(crate) fn held_bytes_of_this_thread() -> isize {
    HELD_BYTES.with(Cell::get)
}

/// Start the peak of the calling thread at its count now.
pub(crate) fn start_peak_of_this_thread() {
    PEAK_BYTES.with(|peak| peak.set(held_bytes_of_this_thread()));
}

/// The most heap bytes that the calling thread held at one time since its
/// last [`start_peak_of_this_thread`].
pub(crate) fn peak_bytes_of_this_thread() -> isize {
    PEAK_BYTES.with(Cell::get)
}

/// The number of heap allocations performed on the calling thread so far.
pub(crate) fn alloc_count_of_this_thread() -> usize {
    ALLOC_COUNT.with(Cell::get)
}

/// Increments the allocation counter of the calling thread without allocating.
fn note_alloc_on_this_thread() {
    let _noted = ALLOC_COUNT.try_with(|count| count.set(count.get().wrapping_add(1)));
}

/// Add `bytes` to the count of the calling thread, and raise its peak to the
/// new count when the count is above it. It neither allocates nor panics; a
/// thread whose locals are gone keeps no count.
fn count_on_this_thread(bytes: isize) {
    let _counted = HELD_BYTES.try_with(|held| {
        let count = held.get().wrapping_add(bytes);
        held.set(count);
        let _peaked = PEAK_BYTES.try_with(|peak| peak.set(peak.get().max(count)));
    });
}

/// `size` as a count. A `Layout` keeps its size at or below `isize::MAX`.
fn signed(size: usize) -> isize {
    isize::try_from(size).unwrap_or(isize::MAX)
}

// SAFETY: each method passes its arguments unchanged to `System`, which
// meets the contract of `GlobalAlloc`. The count is a thread-local `Cell`
// with a constant start value: it neither allocates nor unwinds.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc`.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            note_alloc_on_this_thread();
            count_on_this_thread(signed(layout.size()));
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc_zeroed`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            note_alloc_on_this_thread();
            count_on_this_thread(signed(layout.size()));
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller meets the contract of `GlobalAlloc::dealloc`, and
        // every block of this allocator comes from `System`.
        unsafe { System.dealloc(pointer, layout) };
        count_on_this_thread(signed(layout.size()).wrapping_neg());
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::realloc`, and
        // every block of this allocator comes from `System`.
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            note_alloc_on_this_thread();
            // The new block first: the peak counts both blocks of a move.
            count_on_this_thread(signed(new_size));
            count_on_this_thread(signed(layout.size()).wrapping_neg());
        }
        moved
    }
}
