//! The global allocator of the library's test binary: the system allocator,
//! with a count of the heap bytes that each thread holds. A test reads the
//! count of its own thread before and after a step to see what the step
//! keeps on the heap; the tests that run on other threads do not move it.
//!
//! An allocation adds its size to the count of the thread that makes it,
//! and a free takes its size off the count of the thread that frees it. A
//! test that reads the count runs its work on its own thread (a tokio
//! runtime of one thread), so the work allocates and frees there.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    /// The bytes that this thread allocated and did not free.
    static HELD_BYTES: Cell<isize> = const { Cell::new(0) };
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

/// Add `bytes` to the count of the calling thread. It neither allocates nor
/// panics; a thread whose locals are gone keeps no count.
fn count_on_this_thread(bytes: isize) {
    let _counted = HELD_BYTES.try_with(|held| held.set(held.get().wrapping_add(bytes)));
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
            count_on_this_thread(signed(layout.size()));
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc_zeroed`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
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
            count_on_this_thread(signed(new_size).wrapping_sub(signed(layout.size())));
        }
        moved
    }
}
