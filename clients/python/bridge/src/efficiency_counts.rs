//! Exact count tests and thread-local counting allocator for the Python bridge
//! efficiency catalog (`#3062`). Compiled under `#[cfg(test)]` only.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::Path;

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

#[test]
fn f_c01_hot_bridge_uses_interned_pyo3_strings() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let hot_files = [
        "bridge/completion_queue.rs",
        "loop_occupant.rs",
        "run_tasks.rs",
        "client.rs",
        "attempt.rs",
        "durable_context.rs",
        "app_code.rs",
        "caller_tx.rs",
        "value_codec.rs",
    ];
    let patterns = [
        ".call_method0(\"",
        ".call_method1(\"",
        ".call_method(\"",
        ".getattr(\"",
        ".setattr(\"",
        ".get_item(\"",
        ".set_item(\"",
    ];
    let mut hits = 0_usize;
    for rel in hot_files {
        let text = std::fs::read_to_string(root.join(rel)).expect("read bridge source");
        let prod = text.split("#[cfg(test)]").next().unwrap_or(&text);
        for pat in patterns {
            hits += prod.matches(pat).count();
        }
    }
    assert_eq!(
        hits, 0,
        "F-C01: hot bridge files have {hits} un-interned PyO3 string-literal calls"
    );
}

#[test]
fn f_c10_bridge_log_sites_check_enabled_before_format() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let bridge_files = [
        "bridge/completion_queue.rs",
        "bridge/blocking.rs",
        "bridge/service_run.rs",
    ];
    let mut eager_formats = 0_usize;
    for rel in bridge_files {
        let text = std::fs::read_to_string(root.join(rel)).expect("read bridge source");
        let prod = text.split("#[cfg(test)]").next().unwrap_or(&text);
        for window in prod.split("push_bridge_record(").skip(1) {
            let call_head = &window[..window.len().min(200)];
            if call_head.contains("format!(") {
                eager_formats += 1;
            }
        }
    }
    assert_eq!(
        eager_formats, 0,
        "F-C10: {eager_formats} bridge log sites format! eagerly before checking enabled()"
    );
}

#[test]
fn f_v04_new_segment_borrows_without_to_vec() {
    let text = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/durable_context.rs"),
    )
    .expect("read durable_context.rs");
    let fn_body = text
        .split("fn new_segment")
        .nth(1)
        .and_then(|rest| rest.split("\n}\n").next())
        .expect("new_segment body");
    // `new_segment` now accepts `_EncodedBytes` via `take_vec()` (0 copies of the
    // large carry payload). The remaining `meta.to_vec()` (~80 B) is required by
    // `horsies_core::operations::wire::WireCall { meta: Vec<u8>, values: Vec<u8> }`.
    assert!(
        fn_body.contains("EncodedBytes") && fn_body.contains("take_vec()"),
        "F-V04: CoreDurableContext::new_segment must accept _EncodedBytes via take_vec() to avoid copying large values"
    );
}

#[test]
fn f_c01_avoid_double_box_pin_in_wire_dispatch() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut outer_pins = 0_usize;
    for rel in ["client.rs", "attempt.rs"] {
        let text = std::fs::read_to_string(root.join(rel)).expect("read bridge source");
        let prod = text.split("#[cfg(test)]").next().unwrap_or(&text);
        outer_pins += prod.matches("Box::pin(").count();
    }
    assert_eq!(
        outer_pins, 0,
        "F-C01: client.rs + attempt.rs wrap wire futures in {outer_pins} outer Box::pin() call(s) before call_async/call_blocking also pins"
    );
}
