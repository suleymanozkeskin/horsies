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
//! ([`OwnProcess::runs_here`]). A process that was started for one test of the
//! module by its exact name shares the process with no other test, so that test
//! runs there: it never passes with nothing done.

use perennial_core_model::model_test_support::shared_process::OWN_PROCESS_VARIABLE;
use std::process::Command;

use crate::db_test_support::databases::{
    database_name_prefix, is_valid_prefix, DATABASE_PREFIX_VARIABLE,
};

/// The most test threads of a process of its own.
///
/// Engine tuning: more threads make the module faster and load the test
/// database server more; each test owns its database, so correctness does
/// not depend on the number.
const OWN_PROCESS_TEST_THREADS: &str = "--test-threads=4";

/// A test module that runs in a process of its own.
pub struct OwnProcess {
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
    pub const fn of_module(module: &'static str, database_tag: &'static str) -> Self {
        Self {
            module,
            database_tag,
        }
    }

    /// Whether the tests of this module run in this process: it is the one that
    /// [`OwnProcess::run_module`] started for the module, or it was started for one
    /// test of the module alone. Reads the environment and the arguments of the process.
    pub fn runs_here(&self) -> bool {
        std::env::var(OWN_PROCESS_VARIABLE).is_ok_and(|module| module == self.module)
            || is_for_one_test_of(self.module, std::env::args().skip(1))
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
    pub fn run_module(&self) {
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

/// Whether the arguments `arguments` of a test program start exactly one test, by its exact
/// name, and it is a test of `module`. An argument with `::` counts as a test name, so the
/// value of an option does not. Pure.
fn is_for_one_test_of(module: &str, arguments: impl Iterator<Item = String>) -> bool {
    let mut exact = false;
    let mut names = 0_usize;
    let mut of_the_module = false;
    for argument in arguments {
        exact |= argument == "--exact";
        if argument.contains("::") {
            names += 1;
            of_the_module = argument
                .strip_prefix(module)
                .is_some_and(|rest| rest.starts_with("::"));
        }
    }
    exact && names == 1 && of_the_module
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
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::{is_for_one_test_of, passed_tests, OwnProcess};
    use perennial_core_model::model_test_support::shared_process::assert_no_test_shares_the_process;

    /// The call that gives a module its process, as a source file writes it.
    const CALL: &str = "OwnProcess::of_module(";

    /// The Rust files below `root`.
    fn rust_files_below(root: &Path) -> Vec<PathBuf> {
        let mut files = Vec::new();
        let mut folders = vec![root.to_path_buf()];
        while let Some(folder) = folders.pop() {
            let entries = fs::read_dir(&folder)
                .unwrap_or_else(|error| panic!("read {}: {error}", folder.display()));
            for entry in entries {
                let path = entry.expect("an entry of a source folder").path();
                if path.is_dir() {
                    folders.push(path);
                } else if path.extension().is_some_and(|extension| extension == "rs") {
                    files.push(path);
                }
            }
        }
        files
    }

    /// The text of the next string literal of `text`, and the text after it. The
    /// two arguments of [`CALL`] are literals with no escape. Pure.
    fn next_literal(text: &str) -> Option<(&str, &str)> {
        let (_before, after_the_open_quote) = text.split_once('"')?;
        after_the_open_quote.split_once('"')
    }

    /// The Rust files of each crate of the core (`core/tests/fixtures/crates.toml`).
    fn rust_files_of_the_core() -> Vec<PathBuf> {
        let core = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("the crate is a folder of the core");
        let list = fs::read_to_string(core.join("tests/fixtures/crates.toml"))
            .expect("the list of the crates of the core");
        let list: toml::Table = list.parse().expect("the list of the crates is TOML");
        let repository = core
            .parent()
            .expect("the core is a folder of the repository");
        list["crate"]
            .as_array()
            .expect("a list of crates")
            .iter()
            .map(|entry| entry["folder"].as_str().expect("the folder of a crate"))
            .flat_map(|folder| rust_files_below(&repository.join(folder).join("src")))
            .collect()
    }

    /// The module and the database tag of each [`CALL`] in the source files of
    /// the core, without this file.
    fn modules_and_tags() -> Vec<(String, String)> {
        let this_file = Path::new("db_test_support").join("own_process.rs");
        let mut found = Vec::new();
        for file in rust_files_of_the_core() {
            if file.ends_with(&this_file) {
                continue;
            }
            let text = fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("read {}: {error}", file.display()));
            for (at, call) in text.match_indices(CALL) {
                let arguments = &text[at + call.len()..];
                let Some((module, after_the_module)) = next_literal(arguments) else {
                    panic!("{}: a call with no module literal", file.display());
                };
                let Some((tag, _rest)) = next_literal(after_the_module) else {
                    panic!("{}: a call with no tag literal", file.display());
                };
                found.push((module.to_owned(), tag.to_owned()));
            }
        }
        found
    }

    /// Whether `tag` is lowercase letters and digits, then `_`. Such a tag
    /// begins no other tag of that form. Pure.
    fn is_a_database_tag(tag: &str) -> bool {
        match tag.strip_suffix('_') {
            Some(name) => {
                !name.is_empty()
                    && name
                        .chars()
                        .all(|letter| letter.is_ascii_lowercase() || letter.is_ascii_digit())
            }
            None => false,
        }
    }

    /// Two modules with one tag give their processes one database prefix, and
    /// each process then drops and clones the databases of the other.
    #[test]
    fn each_module_with_a_process_of_its_own_has_a_database_tag_of_its_own() {
        let found = modules_and_tags();
        // A known positive: the scan reaches the calls.
        let known = (
            "test_runtime::lost_reply_tests".to_owned(),
            "lr_".to_owned(),
        );
        assert!(
            found.contains(&known),
            "the scan of the source files found {} calls and not the one of {known:?}",
            found.len()
        );

        let mut modules_of_tag: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (module, tag) in &found {
            modules_of_tag
                .entry(tag.as_str())
                .or_default()
                .push(module.as_str());
        }
        let shared: Vec<(&str, &Vec<&str>)> = modules_of_tag
            .iter()
            .filter(|(_tag, modules)| modules.len() > 1)
            .map(|(tag, modules)| (*tag, modules))
            .collect();
        assert!(
            shared.is_empty(),
            "modules share a database tag: {shared:?}"
        );
        let malformed: Vec<&str> = modules_of_tag
            .keys()
            .copied()
            .filter(|tag| !is_a_database_tag(tag))
            .collect();
        assert!(
            malformed.is_empty(),
            "a database tag is lowercase letters and digits, then `_`: {malformed:?}"
        );
    }

    #[test]
    fn one_test_by_its_exact_name_has_the_process_alone() {
        for (arguments, alone) in [
            (&["--exact", "a::b::one"][..], true),
            (&["a::b::one", "--exact", "--nocapture"], true),
            (&["--exact", "a::b::one", "--test-threads", "4"], true),
            // With no exact name the filter can start other tests too.
            (&["a::b::one"], false),
            // Two tests share the process.
            (&["--exact", "a::b::one", "a::b::two"], false),
            (&["--exact", "a::b::one", "c::other"], false),
            // A test of another module, also of one whose name begins the same.
            (&["--exact", "c::other"], false),
            (&["--exact", "a::bc::one"], false),
            (&[], false),
        ] {
            let given = arguments.iter().map(|argument| (*argument).to_owned());
            assert_eq!(is_for_one_test_of("a::b", given), alone, "{arguments:?}");
        }
    }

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

    /// A module that was renamed, and whose name here was not: its process runs no test, and that is
    /// no success.
    #[test]
    #[should_panic(expected = "no test of test_support::no_such_module ran beside its spawner")]
    fn a_module_that_does_not_exist_is_refused() {
        OwnProcess::of_module("test_support::no_such_module", "nm_").run_module();
    }

    /// The process of this test is shared with the tests of other modules.
    #[test]
    #[should_panic(expected = "a test installs a state of this test for the whole process")]
    fn a_state_for_the_whole_process_is_refused_in_a_shared_process() {
        assert_no_test_shares_the_process("a state of this test");
    }
}
