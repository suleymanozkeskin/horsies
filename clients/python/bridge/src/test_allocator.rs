//! The global allocator of the test binary: the system allocator, with a
//! count of the heap bytes that each thread holds. A test reads the count
//! of its own thread before and after a call to see what the call keeps on
//! the heap; the tests that run on other threads do not move it.
//!
//! An allocation adds its size to the count of the thread that makes it,
//! and a free takes its size off the count of the thread that frees it.
//! The Python interpreter allocates with its own allocator: Python objects
//! are not counted, the Rust data that a Python class holds is.
//!
//! Two more readings per thread: the highest count since the last reset
//! (`peak_bytes_of_this_thread`), and the number of allocations made
//! (`allocations_of_this_thread`: an allocation, a zeroed allocation, or a
//! `realloc` that grows a block).

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    /// The bytes that this thread allocated and did not free.
    static HELD_BYTES: Cell<isize> = const { Cell::new(0) };
    /// The highest value of `HELD_BYTES` since the last reset.
    static PEAK_BYTES: Cell<isize> = const { Cell::new(0) };
    /// The allocations that this thread made.
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

/// The system allocator, with a count of the bytes that each thread holds.
pub struct CountingAllocator;

/// The heap bytes that the calling thread allocated and did not free.
pub fn held_bytes_of_this_thread() -> isize {
    HELD_BYTES.with(Cell::get)
}

/// The highest count of the calling thread since the last call of this
/// function: the peak that the code between two calls reached. The peak
/// restarts at the current count.
pub fn take_peak_bytes_of_this_thread() -> isize {
    let peak = PEAK_BYTES.with(Cell::get);
    PEAK_BYTES.with(|cell| cell.set(HELD_BYTES.with(Cell::get)));
    peak
}

/// The allocations that the calling thread made so far.
pub fn allocations_of_this_thread() -> usize {
    ALLOCATIONS.with(Cell::get)
}

/// Add `bytes` to the count of the calling thread. It neither allocates nor
/// panics; a thread whose locals are gone keeps no count.
fn count_on_this_thread(bytes: isize) {
    let _counted = HELD_BYTES.try_with(|held| {
        let now = held.get().wrapping_add(bytes);
        held.set(now);
        let _peak = PEAK_BYTES.try_with(|peak| {
            if now > peak.get() {
                peak.set(now);
            }
        });
    });
}

/// Count one allocation on the calling thread. It neither allocates nor
/// panics.
fn count_allocation_on_this_thread() {
    let _counted = ALLOCATIONS.try_with(|count| count.set(count.get().wrapping_add(1)));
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
            count_allocation_on_this_thread();
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc_zeroed`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            count_on_this_thread(signed(layout.size()));
            count_allocation_on_this_thread();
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
            if new_size > layout.size() {
                count_allocation_on_this_thread();
            }
        }
        moved
    }
}
