//! The encoder as Python sees it, with the counting allocator of the test
//! binary: what the encode keeps on the Rust heap, and how often it
//! allocates. Python objects are not counted (`test_allocator`).

use std::ffi::CStr;

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyModule};

use super::add_encode;
use super::blocks::BLOCK_BYTES;
use super::walk::{str_keyed_entries, KeyRule};

/// The characters of the long result: 64 MiB.
const LONG_RESULT_CHARS: usize = 64 << 20;

/// The text around an ok value: `{"__h_task_result__":true,"ok":` and
/// `,"err":null}`, and the two quotes of a string.
const ENVELOPE_AND_QUOTES_BYTES: usize = 31 + 12 + 2;

/// The entries of the big dict.
const BIG_DICT_ENTRIES: usize = 1_000_000;

/// The code that builds the plan of a `str` and the stand-in for the spans of
/// the run (`ExcludedSpans`): `excluded()` gives a context manager.
const SETUP: &CStr = c"import contextlib

class Spans:
    @contextlib.contextmanager
    def excluded(self):
        yield

spans = Spans()
class Codec:
    measured = False

    def encode(self, value, spans):
        return value

plan = core.build_encode_plan([('str', (), Codec())], 0)
";

/// Run `code` with the encoder as `core`. Returns the globals after the run.
fn run_python<'py>(
    py: Python<'py>,
    code: &CStr,
    globals: Option<Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyDict>> {
    let globals = match globals {
        Some(held) => held,
        None => {
            let module = PyModule::new(py, "encode_under_test")?;
            add_encode(&module)?;
            let fresh = PyDict::new(py);
            fresh.set_item("core", &module)?;
            fresh
        }
    };
    py.run(code, Some(&globals), None)?;
    Ok(globals)
}

/// A 64 MiB result holds, on the Rust heap, the bytes of its text and at most
/// one block more, at its peak and when the encode ends, in blocks of
/// `BLOCK_BYTES`. A join of the blocks would peak at twice the text. One
/// buffer that grows by doubling holds the text in one block. The walk writes
/// a long string in pieces of one block, so the capacity of that buffer can
/// stay under the heap bound of this test: the block count catches it.
#[cfg(not(target_env = "musl"))]
#[test]
fn a_64_mib_result_peaks_at_the_text_and_one_block() {
    use crate::test_allocator::{held_bytes_of_this_thread, take_peak_bytes_of_this_thread};

    let text_bytes = isize::try_from(LONG_RESULT_CHARS + ENVELOPE_AND_QUOTES_BYTES)
        .expect("the size fits an isize");
    let one_block = isize::try_from(BLOCK_BYTES).expect("the size fits an isize");
    Python::initialize();
    Python::attach(|py| {
        let globals = run_python(py, SETUP, None)?;
        let globals = run_python(py, c"value = 'x' * 67108864", Some(globals))?;
        let _peak_so_far = take_peak_bytes_of_this_thread();
        let before = held_bytes_of_this_thread();

        let globals = run_python(
            py,
            c"written = core.encode_ok_value(plan, value, spans)",
            Some(globals),
        )?;

        let peak = take_peak_bytes_of_this_thread() - before;
        let held = held_bytes_of_this_thread() - before;
        let written = globals.get_item("written")?.expect("the code sets written");
        let byte_count: usize = written.getattr("byte_count")?.extract()?;
        assert_eq!(
            byte_count,
            LONG_RESULT_CHARS + ENVELOPE_AND_QUOTES_BYTES,
            "the encode wrote the whole result"
        );
        let block_count: usize = written.getattr("block_count")?.extract()?;
        assert_eq!(
            block_count,
            byte_count.div_ceil(BLOCK_BYTES),
            "the encode holds the text in blocks of {BLOCK_BYTES} bytes"
        );
        assert!(
            peak <= text_bytes + one_block,
            "the encode peaked at {peak} heap bytes for a {text_bytes} byte text; the bound \
             is the text and one block of {one_block} bytes"
        );
        assert!(
            held <= text_bytes + one_block,
            "the encode holds {held} heap bytes for a {text_bytes} byte text; the bound is \
             the text and one block of {one_block} bytes"
        );
        Ok::<(), PyErr>(())
    })
    .expect("the encode runs");
}

/// The entries of a dict are read into one vector of the size of the dict: a
/// dict of a million entries is one allocation, not a vector that grows.
#[cfg(not(target_env = "musl"))]
#[test]
fn the_entry_vector_of_a_dict_of_a_million_entries_is_one_allocation() {
    use crate::test_allocator::allocations_of_this_thread;

    Python::initialize();
    Python::attach(|py| {
        let globals = run_python(
            py,
            c"big = {f'key{number}': number for number in range(1000000)}",
            None,
        )?;
        let big = globals
            .get_item("big")?
            .expect("the code sets big")
            .cast_into::<PyDict>()
            .map_err(PyErr::from)?;
        assert_eq!(big.len(), BIG_DICT_ENTRIES);

        let before = allocations_of_this_thread();
        let entries = str_keyed_entries(&big, KeyRule::ExactText).expect("every key is a str");
        let allocations = allocations_of_this_thread() - before;

        assert_eq!(entries.len(), BIG_DICT_ENTRIES);
        assert_eq!(
            allocations, 1,
            "the read of {BIG_DICT_ENTRIES} entries made {allocations} allocations; one vector \
             of the size of the dict is one"
        );
        Ok::<(), PyErr>(())
    })
    .expect("the dict is read");
}

/// A key that is not a `str`, or is a subclass where the rule asks for an
/// exact `str`, gives no entries.
#[test]
fn a_key_of_another_type_gives_no_entries() {
    Python::initialize();
    Python::attach(|py| {
        let globals = run_python(
            py,
            c"class Name(str):
    pass

by_int = {1: 1}
by_subclass = {Name('a'): 1}
",
            None,
        )?;
        let by_int = globals
            .get_item("by_int")?
            .expect("the code sets by_int")
            .cast_into::<PyDict>()
            .map_err(PyErr::from)?;
        let by_subclass = globals
            .get_item("by_subclass")?
            .expect("the code sets by_subclass")
            .cast_into::<PyDict>()
            .map_err(PyErr::from)?;

        assert!(str_keyed_entries(&by_int, KeyRule::ExactText).is_none());
        assert!(str_keyed_entries(&by_int, KeyRule::AnyText).is_none());
        assert!(str_keyed_entries(&by_subclass, KeyRule::ExactText).is_none());
        assert_eq!(
            str_keyed_entries(&by_subclass, KeyRule::AnyText)
                .expect("a subclass of str is a str")
                .len(),
            1
        );
        Ok::<(), PyErr>(())
    })
    .expect("the keys are read");
}
