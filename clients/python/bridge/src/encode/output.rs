//! Zero-copy handle over encoded canonical UTF-8 JSON stored in `ResultBlocks`.
//!
//! Task body returns and internal wire sends pass `EncodedOutput` directly back
//! into the Rust bridge (`app_code.rs`, `client.rs`, etc.), handing over the
//! underlying `ResultBlocks` without allocating a Python `bytes` object or
//! copying a single byte.

use std::sync::{Mutex, PoisonError};

use perennial_core::host::ResultBlocks;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// Owned canonical UTF-8 JSON bytes in 1 MiB blocks, ready for zero-copy
/// handoff to the Rust bridge or lazy materialization as Python `bytes`.
///
/// The internal lock only moves pure Rust `ResultBlocks` (never invokes any
/// Python code or drops any Python object while held).
#[pyclass(module = "perennial._core", frozen)]
pub struct EncodedOutput {
    blocks: Mutex<Option<ResultBlocks>>,
    len: usize,
}

impl EncodedOutput {
    pub(crate) fn from_result_blocks(blocks: ResultBlocks) -> Self {
        let len = blocks.len();
        Self {
            blocks: Mutex::new(Some(blocks)),
            len,
        }
    }

    /// Take the `ResultBlocks` with zero byte copies. Returns `None` if
    /// already consumed.
    pub(crate) fn take_blocks(&self) -> Option<ResultBlocks> {
        self.blocks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// Take the bytes as one `Vec<u8>`. Zero copies when only one block exists.
    pub(crate) fn take_vec(&self) -> Option<Vec<u8>> {
        self.take_blocks().map(ResultBlocks::into_vec)
    }

    /// Clone the bytes without consuming (for fallback/inspection paths).
    pub(crate) fn copy_to_vec(&self) -> Option<Vec<u8>> {
        let guard = self.blocks.lock().unwrap_or_else(PoisonError::into_inner);
        let blocks = guard.as_ref()?;
        let mut out = Vec::with_capacity(blocks.len());
        for i in 0..blocks.block_count() {
            if let Some(slice) = blocks.block(i) {
                out.extend_from_slice(slice);
            }
        }
        Some(out)
    }
}

#[pymethods]
impl EncodedOutput {
    #[getter]
    fn size_bytes(&self) -> usize {
        self.len
    }

    fn __len__(&self) -> usize {
        self.len
    }

    /// Materialize into a Python `bytes` object, consuming the blocks and
    /// freeing each 1 MiB block as it copies into the `PyBytes` buffer.
    fn take_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let Some(blocks) = self.take_blocks() else {
            return Err(PyRuntimeError::new_err(
                "EncodedOutput has already been consumed",
            ));
        };
        result_blocks_into_pybytes(py, &blocks)
    }

    /// Copy into a Python `bytes` object without consuming the blocks.
    fn to_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = self
            .copy_to_vec()
            .ok_or_else(|| PyRuntimeError::new_err("EncodedOutput has already been consumed"))?;
        Ok(PyBytes::new(py, &bytes))
    }
}

/// Copy `ResultBlocks` directly into `PyBytes::new_with` without creating an
/// intermediate joined `Vec<u8>`.
pub(crate) fn result_blocks_into_pybytes<'py>(
    py: Python<'py>,
    blocks: &ResultBlocks,
) -> PyResult<Bound<'py, PyBytes>> {
    let total = blocks.len();
    PyBytes::new_with(py, total, |dst| {
        let mut offset = 0usize;
        for i in 0..blocks.block_count() {
            if let Some(slice) = blocks.block(i) {
                let len = slice.len();
                dst[offset..offset + len].copy_from_slice(slice);
                offset += len;
            }
        }
        Ok(())
    })
}
