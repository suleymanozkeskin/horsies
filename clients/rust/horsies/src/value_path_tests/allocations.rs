//! The global allocator of the test binary of this library: the system allocator, with counts for each thread. A test
//! runs its work on its own thread, so tests on other threads do not change its counts.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// What one thread did with the heap since [`measured`] started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct HeapUse {
    /// The calls that made or grew a block.
    pub(super) allocations: u64,
    /// The bytes of the blocks that were made, and of each block that grew: its new size.
    pub(super) allocated_bytes: u64,
    /// The bytes that the thread holds more than at the start.
    held_bytes: i64,
    /// The most that `held_bytes` was. A block that moves while it grows counts two times.
    pub(super) peak_bytes: i64,
}

thread_local! {
    static HEAP_USE: Cell<HeapUse> = const {
        Cell::new(HeapUse { allocations: 0, allocated_bytes: 0, held_bytes: 0, peak_bytes: 0 })
    };
}

struct CountingAllocator;

#[global_allocator]
static GLOBAL_ALLOCATOR: CountingAllocator = CountingAllocator;

/// Runs `work` and gives its result with what it did with the heap of this thread.
pub(super) fn measured<T>(work: impl FnOnce() -> T) -> (T, HeapUse) {
    HEAP_USE.with(|heap| heap.set(HeapUse::default()));
    let result = work();
    (result, HEAP_USE.with(Cell::get))
}

fn signed(size: usize) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

/// Neither allocates nor panics. A thread whose locals are gone keeps no count.
fn made(size: usize) {
    let _counted = HEAP_USE.try_with(|heap| {
        let mut now = heap.get();
        now.allocations += 1;
        now.allocated_bytes = now.allocated_bytes.wrapping_add(size as u64);
        now.held_bytes = now.held_bytes.wrapping_add(signed(size));
        now.peak_bytes = now.peak_bytes.max(now.held_bytes);
        heap.set(now);
    });
}

fn freed(size: usize) {
    let _counted = HEAP_USE.try_with(|heap| {
        let mut now = heap.get();
        now.held_bytes = now.held_bytes.wrapping_sub(signed(size));
        heap.set(now);
    });
}

// SAFETY: each method passes its arguments unchanged to `System`, which meets the contract of `GlobalAlloc`. The counts
// are in a thread-local `Cell` with a constant start value: they neither allocate nor unwind.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        made(layout.size());
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        made(layout.size());
        // SAFETY: the caller meets the contract of `GlobalAlloc::alloc_zeroed`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        freed(layout.size());
        // SAFETY: the caller meets the contract of `GlobalAlloc::dealloc`; each block comes from `System`.
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // The new block first: a block that moves is in memory two times while its bytes are copied.
        made(new_size);
        freed(layout.size());
        // SAFETY: the caller meets the contract of `GlobalAlloc::realloc`; each block comes from `System`.
        unsafe { System.realloc(pointer, layout, new_size) }
    }
}
