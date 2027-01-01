//! Thread-local allocation counter for bridge efficiency count tests.
//! Compiled only under `#[cfg(test)]`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

const LARGE_ALLOC_THRESHOLD: usize = 65_536;

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
    static LARGE_ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
    static ALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
}

pub struct CountingAllocator;

// SAFETY: Every method delegates directly to `std::alloc::System` with the exact
// same layout and pointer invariants, updating only thread-local `Cell<usize>` counters.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ACTIVE.with(|active| {
            if active.get() {
                ALLOC_COUNT.with(|c| c.set(c.get() + 1));
                ALLOC_BYTES.with(|b| b.set(b.get() + layout.size()));
                if layout.size() >= LARGE_ALLOC_THRESHOLD {
                    LARGE_ALLOC_COUNT.with(|c| c.set(c.get() + 1));
                }
            }
        });
        // SAFETY: forwarded directly to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded directly to the system allocator.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ACTIVE.with(|active| {
            if active.get() {
                ALLOC_COUNT.with(|c| c.set(c.get() + 1));
                ALLOC_BYTES.with(|b| b.set(b.get() + layout.size()));
                if layout.size() >= LARGE_ALLOC_THRESHOLD {
                    LARGE_ALLOC_COUNT.with(|c| c.set(c.get() + 1));
                }
            }
        });
        // SAFETY: forwarded directly to the system allocator.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ACTIVE.with(|active| {
            if active.get() {
                ALLOC_COUNT.with(|c| c.set(c.get() + 1));
                ALLOC_BYTES.with(|b| b.set(b.get() + new_size));
                if new_size >= LARGE_ALLOC_THRESHOLD {
                    LARGE_ALLOC_COUNT.with(|c| c.set(c.get() + 1));
                }
            }
        });
        // SAFETY: forwarded directly to the system allocator.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AllocCounts {
    pub allocs: usize,
    pub large_allocs: usize,
    pub bytes: usize,
}

/// Measure allocations made on the current thread while running `f`.
pub fn measure_allocs<T>(f: impl FnOnce() -> T) -> (T, AllocCounts) {
    ALLOC_COUNT.with(|c| c.set(0));
    LARGE_ALLOC_COUNT.with(|c| c.set(0));
    ALLOC_BYTES.with(|b| b.set(0));
    ACTIVE.with(|a| a.set(true));
    let out = f();
    ACTIVE.with(|a| a.set(false));
    let counts = AllocCounts {
        allocs: ALLOC_COUNT.with(Cell::get),
        large_allocs: LARGE_ALLOC_COUNT.with(Cell::get),
        bytes: ALLOC_BYTES.with(Cell::get),
    };
    (out, counts)
}
