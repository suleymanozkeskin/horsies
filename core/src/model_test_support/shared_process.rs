//! A state of the whole process is not shared by two tests.

/// The variable that the spawner sets in the process that it starts: the
/// path of the module that the process runs.
pub(crate) const OWN_PROCESS_VARIABLE: &str = "PERENNIAL_TEST_OWN_PROCESS_MODULE";

/// Asserts that this process was started for one test module. `state` is what the caller is about to
/// change for the whole process: in the shared process the tests beside it would meet the change.
///
/// # Panics
///
/// In a process that the tests of several modules share.
pub(crate) fn assert_no_test_shares_the_process(state: &str) {
    assert!(
        std::env::var_os(OWN_PROCESS_VARIABLE).is_some(),
        "a test installs {state} for the whole process, which other tests share: give its module a \
         process of its own (`OwnProcess`)"
    );
}
