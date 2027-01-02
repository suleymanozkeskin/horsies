//! The command that starts a child process of a worker.

use std::ffi::OsString;
use std::path::PathBuf;

/// The program of a child and its leading arguments. The spawner appends
/// the descriptor number of the child's socket and the worker's pid, as the
/// Python child program reads them (`child_main <fd> <worker pid>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildCommand {
    pub program: PathBuf,
    pub args: Vec<OsString>,
}
