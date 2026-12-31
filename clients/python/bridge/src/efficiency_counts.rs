//! The thread-local counting allocator of the exact count tests of the Python
//! bridge. Compiled under `#[cfg(test)]` only.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

pub(crate) struct CountingAllocator;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AllocStats {
    pub(crate) allocs: usize,
    pub(crate) bytes: usize,
    pub(crate) large_allocs: usize,
    pub(crate) large_bytes: usize,
}

#[derive(Clone, Copy)]
struct CounterState {
    active: bool,
    large_threshold: usize,
    stats: AllocStats,
}

impl CounterState {
    const IDLE: Self = Self {
        active: false,
        large_threshold: usize::MAX,
        stats: AllocStats {
            allocs: 0,
            bytes: 0,
            large_allocs: 0,
            large_bytes: 0,
        },
    };
}

thread_local! {
    static COUNTER_STATE: Cell<CounterState> = const { Cell::new(CounterState::IDLE) };
}

fn record_size(size: usize) {
    let _ = COUNTER_STATE.try_with(|cell| {
        let mut st = cell.get();
        if st.active {
            st.stats.allocs += 1;
            st.stats.bytes += size;
            if size >= st.large_threshold {
                st.stats.large_allocs += 1;
                st.stats.large_bytes += size;
            }
            cell.set(st);
        }
    });
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_size(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_size(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

pub(crate) fn measure_allocs<T>(f: impl FnOnce() -> T) -> (T, AllocStats) {
    measure_allocs_with_threshold(usize::MAX, f)
}

pub(crate) fn measure_allocs_with_threshold<T>(
    large_threshold: usize,
    f: impl FnOnce() -> T,
) -> (T, AllocStats) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            COUNTER_STATE.with(|cell| {
                let mut st = cell.get();
                st.active = false;
                cell.set(st);
            });
        }
    }

    COUNTER_STATE.with(|cell| {
        cell.set(CounterState {
            active: true,
            large_threshold,
            stats: AllocStats::default(),
        });
    });
    let _guard = Reset;
    let out = f();
    let stats = COUNTER_STATE.with(|cell| {
        let mut st = cell.get();
        st.active = false;
        cell.set(st);
        st.stats
    });
    (out, stats)
}
