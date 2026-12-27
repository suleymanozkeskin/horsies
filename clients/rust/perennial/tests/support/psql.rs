//! The `psql` program that a test starts to make and drop its own database.

use std::process::Command;

/// A new `psql` command: the program that `PERENNIAL_TEST_PSQL` names, or `psql` from the path.
pub fn psql() -> Command {
    Command::new(std::env::var("PERENNIAL_TEST_PSQL").unwrap_or_else(|_| "psql".to_owned()))
}
