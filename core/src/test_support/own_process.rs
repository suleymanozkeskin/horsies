//! Tests that run in a process of their own.
//!
//! The role of a process that runs task bodies belongs to the process, and
//! the in-process child host tests of this test binary mark their process
//! with it. A client call of a marked process is refused with
//! `AppCallInsideWorkerChildProcess`, so a test module that makes client
//! calls cannot share the process with those tests. Such a module names its
//! tests ([`OwnProcess`]); one spawner test of the module starts the test
//! binary for the module alone ([`OwnProcess::run_module`]), and each other
//! test of the module returns at once in any other process
//! ([`OwnProcess::runs_here`]).

use std::process::Command;

use super::{database_name_prefix, is_valid_prefix, DATABASE_PREFIX_VARIABLE};

/// The variable that the spawner sets in the process that it starts: the
/// path of the module that the process runs.
const OWN_PROCESS_VARIABLE: &str = "HORSIES_TEST_OWN_PROCESS_MODULE";

/// The most test threads of a process of its own.
///
/// Engine tuning: more threads make the module faster and load the test
/// database server more; each test owns its database, so correctness does
/// not depend on the number.
const OWN_PROCESS_TEST_THREADS: &str = "--test-threads=4";

/// A test module that runs in a process of its own.
pub(crate) struct OwnProcess {
    /// The path of the module in the library, as a test name begins it
    /// (`test_runtime::lost_reply_tests`).
    module: &'static str,
    /// The end of the database name prefix of the process of its own: lowercase
    /// letters and digits, then `_`. No two modules share a tag, and no tag
    /// begins another tag.
    database_tag: &'static str,
}

impl OwnProcess {
    /// The module `module` with the database tag `database_tag`.
    pub(crate) const fn of_module(module: &'static str, database_tag: &'static str) -> Self {
        Self {
            module,
            database_tag,
        }
    }

    /// Whether this process is the one that [`OwnProcess::run_module`]
    /// started for this module. Reads the process environment.
    pub(crate) fn runs_here(&self) -> bool {
        std::env::var(OWN_PROCESS_VARIABLE).is_ok_and(|module| module == self.module)
    }

    /// Runs the tests of the module in a process of their own, where no
    /// child host booted, and asserts that they passed. Returns at once in
    /// each process of its own, of this module or of another one.
    ///
    /// The started process names its databases with the prefix of this
    /// process without its last `_`, then the database tag: the prefix of
    /// this process is no prefix of it, so neither process drops or clones
    /// the databases of the other.
    ///
    /// # Panics
    ///
    /// When the process does not start, ends with a failure, or runs no test
    /// of the module: the test fails with the report of the process.
    pub(crate) fn run_module(&self) {
        // Also in the process of an outer module: that process runs the outer module only.
        if std::env::var_os(OWN_PROCESS_VARIABLE).is_some() {
            return;
        }
        let parent_prefix = database_name_prefix();
        let own_prefix = format!(
            "{}{}",
            parent_prefix.trim_end_matches('_'),
            self.database_tag
        );
        assert!(
            is_valid_prefix(&own_prefix),
            "the database prefix {own_prefix:?} of the process of its own is no test prefix"
        );
        let run = Command::new(std::env::current_exe().expect("the test binary"))
            .args([&format!("{}::", self.module), OWN_PROCESS_TEST_THREADS])
            .env(OWN_PROCESS_VARIABLE, self.module)
            .env(DATABASE_PREFIX_VARIABLE, &own_prefix)
            .output()
            .expect("the test process runs");
        let report = String::from_utf8_lossy(&run.stdout);
        assert!(
            run.status.success(),
            "{}: {:?}: {report}{}",
            self.module,
            run.status,
            String::from_utf8_lossy(&run.stderr)
        );
        // The spawner test itself is one of them: it returns at once there.
        assert!(
            passed_tests(&report).is_some_and(|passed| passed > 1),
            "no test of {} ran beside its spawner: {report}",
            self.module
        );
    }
}

/// The count of the passed tests in the `report` of a test program whose tests all
/// passed; `None` for any other text. Pure.
fn passed_tests(report: &str) -> Option<u32> {
    let (_, counts) = report.split_once("test result: ok. ")?;
    let (passed, _) = counts.split_once(" passed; 0 failed")?;
    passed.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::passed_tests;

    #[test]
    fn the_count_of_a_report_is_read_only_when_all_tests_passed() {
        let ended = "ignored; 0 measured; 9 filtered out; finished in 0.10s";
        for (report, passed) in [
            (
                format!("test result: ok. 5 passed; 0 failed; 0 {ended}"),
                Some(5),
            ),
            (
                format!("test result: ok. 0 passed; 0 failed; 0 {ended}"),
                Some(0),
            ),
            (
                format!("test result: FAILED. 4 passed; 1 failed; 0 {ended}"),
                None,
            ),
            ("the program ended early".to_owned(), None),
        ] {
            assert_eq!(passed_tests(&report), passed, "{report}");
        }
    }
}
