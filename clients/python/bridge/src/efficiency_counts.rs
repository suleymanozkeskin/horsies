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

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
    static LARGE_THRESHOLD: Cell<usize> = const { Cell::new(usize::MAX) };
    static LARGE_ALLOCS: Cell<usize> = const { Cell::new(0) };
    static LARGE_BYTES: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ACTIVE.try_with(|active| {
            if active.get() {
                ALLOCS.with(|c| c.set(c.get() + 1));
                BYTES.with(|b| b.set(b.get() + layout.size()));
                LARGE_THRESHOLD.with(|t| {
                    if layout.size() >= t.get() {
                        LARGE_ALLOCS.with(|c| c.set(c.get() + 1));
                        LARGE_BYTES.with(|b| b.set(b.get() + layout.size()));
                    }
                });
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = ACTIVE.try_with(|active| {
            if active.get() {
                ALLOCS.with(|c| c.set(c.get() + 1));
                BYTES.with(|b| b.set(b.get() + new_size));
                LARGE_THRESHOLD.with(|t| {
                    if new_size >= t.get() {
                        LARGE_ALLOCS.with(|c| c.set(c.get() + 1));
                        LARGE_BYTES.with(|b| b.set(b.get() + new_size));
                    }
                });
            }
        });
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
            ACTIVE.with(|a| a.set(false));
        }
    }

    ALLOCS.with(|c| c.set(0));
    BYTES.with(|b| b.set(0));
    LARGE_THRESHOLD.with(|t| t.set(large_threshold));
    LARGE_ALLOCS.with(|c| c.set(0));
    LARGE_BYTES.with(|b| b.set(0));
    ACTIVE.with(|a| a.set(true));
    let _guard = Reset;
    let out = f();
    ACTIVE.with(|a| a.set(false));
    let stats = AllocStats {
        allocs: ALLOCS.with(Cell::get),
        bytes: BYTES.with(Cell::get),
        large_allocs: LARGE_ALLOCS.with(Cell::get),
        large_bytes: LARGE_BYTES.with(Cell::get),
    };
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
        for window in prod.split("log_bridge(").skip(1) {
            let call_head = &window[..window.len().min(160)];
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
        .split("fn new_segment(")
        .nth(1)
        .and_then(|rest| rest.split("\n    #[getter]").next())
        .expect("new_segment body");
    let copies = fn_body.matches(".to_vec()").count();
    assert_eq!(
        copies, 0,
        "F-V04: synchronous CoreDurableContext::new_segment calls .to_vec() {copies} time(s) before passing &call"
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
