//! A folder of one test.

use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------

/// A directory of one test, removed at the end of the test.
pub struct TestDir(PathBuf);

impl TestDir {
    #[expect(
        clippy::new_without_default,
        reason = "it creates a folder: a default value would hide that"
    )]
    pub fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("perennial-slots-{}", Uuid::new_v4().simple()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// The path of `name` in the directory, as script text.
    pub fn file(&self, name: &str) -> String {
        self.0.join(name).display().to_string()
    }

    /// The lines of `name`, or none when the file does not exist yet.
    pub fn lines(&self, name: &str) -> Vec<String> {
        match std::fs::read_to_string(self.0.join(name)) {
            Ok(text) => text.lines().map(str::to_owned).collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("the test file {name} could not be read: {error}"),
        }
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        // A file that a killed child still writes may refuse the removal;
        // the temporary directory of the OS then keeps it.
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
