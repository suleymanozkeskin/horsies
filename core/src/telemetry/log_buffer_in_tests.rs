//! The lines of a log subscriber, for the tests.

use std::io;
use std::io::Write;
use std::sync::{Arc, Mutex};

/// A writer that keeps its bytes where the test can read them.
#[derive(Clone, Default)]
pub(crate) struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    pub(crate) fn text(&self) -> String {
        let bytes = self.0.lock().expect("the buffer lock").clone();
        String::from_utf8(bytes).expect("the lines are UTF-8")
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("the buffer lock")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
