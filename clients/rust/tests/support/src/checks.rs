//! The checks of a test program that runs with no test harness (`harness = false`): such a program is also a worker or
//! a child process, so its `main` cannot belong to the harness.
//!
//! The program prints each result as the harness prints it, and takes the words of the command line as the harness
//! takes them: it runs the checks whose name holds one of them, and leaves out those whose name holds a word after
//! `--skip`. The other options of the harness change nothing.

/// The options of the test harness that take the next word as their value.
const OPTIONS_WITH_A_VALUE: [&str; 4] = ["--test-threads", "--format", "--color", "--logfile"];

/// The checks of one program: which ones the command line asks for, and how many passed and failed.
#[derive(Debug)]
pub struct Checks {
    words: Words,
    passed: usize,
    failed: usize,
}

/// The words of a command line.
#[derive(Debug, Default, PartialEq, Eq)]
struct Words {
    /// A check runs when its name holds one of these, or when there is none.
    wanted: Vec<String>,
    /// A check whose name holds one of these does not run.
    skipped: Vec<String>,
}

impl Checks {
    /// The checks that the command line of this process asks for.
    pub fn of_command_line() -> Checks {
        Checks::of_words(words_of(std::env::args().skip(1)))
    }

    fn of_words(words: Words) -> Checks {
        Checks {
            words,
            passed: 0,
            failed: 0,
        }
    }

    /// Whether the command line asks for the check `name`.
    pub fn wants(&self, name: &str) -> bool {
        let holds = |word: &String| name.contains(word.as_str());
        let Words { wanted, skipped } = &self.words;
        (wanted.is_empty() || wanted.iter().any(holds)) && !skipped.iter().any(holds)
    }

    /// Runs the check `name` when the command line asks for it, and prints its result.
    pub fn run(&mut self, name: &str, check: impl FnOnce() -> Result<(), String>) {
        if self.wants(name) {
            self.report(name, check());
        }
    }

    /// Prints the result of the check `name`.
    pub fn report(&mut self, name: &str, result: Result<(), String>) {
        match result {
            Ok(()) => {
                println!("test {name} ... ok");
                self.passed += 1;
            }
            Err(cause) => {
                println!("test {name} ... FAILED: {cause}");
                self.failed += 1;
            }
        }
    }

    /// The end of the program. Prints how many checks ran: a word that no name holds runs none. Panics when a check
    /// failed.
    pub fn finish(self) {
        let Checks { passed, failed, .. } = self;
        let result = match failed {
            0 => "ok",
            _ => "FAILED",
        };
        println!("\ntest result: {result}. {passed} passed; {failed} failed\n");
        assert!(failed == 0, "{failed} checks failed");
    }
}

/// The words of the command line `arguments`. An option of the harness and its value are none, but for `--skip`. Pure.
fn words_of(arguments: impl Iterator<Item = String>) -> Words {
    let mut words = Words::default();
    let mut arguments = arguments;
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--skip" => words.skipped.extend(arguments.next()),
            option if OPTIONS_WITH_A_VALUE.contains(&option) => {
                let _value = arguments.next();
            }
            option if option.starts_with('-') => {}
            _ => words.wanted.push(argument),
        }
    }
    words
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checks(line: &str) -> Checks {
        Checks::of_words(words_of(line.split_whitespace().map(str::to_owned)))
    }

    #[test]
    fn an_option_and_its_value_are_no_words() {
        assert_eq!(
            checks("--test-threads 1 --nocapture").words,
            Words::default()
        );
        assert_eq!(
            checks("suspend --color never timeout").words.wanted,
            ["suspend", "timeout"]
        );
    }

    #[test]
    fn a_program_with_no_word_wants_each_check_and_one_with_a_word_the_checks_that_hold_it() {
        assert!(checks("").wants("a_body_returns"));
        assert!(checks("suspend").wants("a_body_ends_at_a_suspend"));
        assert!(!checks("suspend").wants("a_body_returns"));
    }

    #[test]
    fn a_check_that_holds_a_word_after_skip_does_not_run() {
        assert!(!checks("--skip suspend").wants("a_body_ends_at_a_suspend"));
        assert!(checks("--skip suspend").wants("a_body_returns"));
        assert!(!checks("a_body --skip suspend").wants("a_body_ends_at_a_suspend"));
    }

    #[test]
    fn the_end_counts_what_passed_and_what_failed() {
        let mut checks = checks("");
        checks.report("a_check_that_passes", Ok(()));
        assert_eq!((checks.passed, checks.failed), (1, 0));
        checks.report("a_check_that_fails", Err("a cause".to_owned()));
        assert_eq!((checks.passed, checks.failed), (1, 1));
    }
}
