//! The checks of a test program that runs with no test harness (`harness = false`): such a program is also a worker or
//! a child process, so its `main` cannot belong to the harness.
//!
//! The program prints each result as the harness prints it, and takes the words of the command line as the harness
//! takes them: it runs the checks whose name holds one of them.

/// The options of the test harness that take the next word as their value.
const OPTIONS_WITH_A_VALUE: [&str; 5] = [
    "--test-threads",
    "--skip",
    "--format",
    "--color",
    "--logfile",
];

/// The checks of one program: which ones the command line asks for, and how many failed.
#[derive(Debug)]
pub struct Checks {
    words: Vec<String>,
    failed: usize,
}

impl Checks {
    /// The checks that the command line of this process asks for.
    pub fn of_command_line() -> Checks {
        Checks {
            words: filter_words(std::env::args().skip(1)),
            failed: 0,
        }
    }

    /// Whether the command line asks for the check `name`: it has no word, or one that stands in the name.
    pub fn wants(&self, name: &str) -> bool {
        self.words.is_empty() || self.words.iter().any(|word| name.contains(word.as_str()))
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
            Ok(()) => println!("test {name} ... ok"),
            Err(cause) => {
                println!("test {name} ... FAILED: {cause}");
                self.failed += 1;
            }
        }
    }

    /// The end of the program. Panics when a check failed.
    pub fn finish(self) {
        assert!(self.failed == 0, "{} checks failed", self.failed);
    }
}

/// The words of a command line that are neither an option nor the value of one. Pure.
fn filter_words(arguments: impl Iterator<Item = String>) -> Vec<String> {
    let mut words = Vec::new();
    let mut arguments = arguments;
    while let Some(argument) = arguments.next() {
        if OPTIONS_WITH_A_VALUE.contains(&argument.as_str()) {
            let _value = arguments.next();
        } else if !argument.starts_with('-') {
            words.push(argument);
        }
    }
    words
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        filter_words(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn an_option_and_its_value_are_no_words() {
        assert_eq!(words("--test-threads 1 --nocapture"), Vec::<String>::new());
        assert_eq!(
            words("suspend --skip other timeout"),
            ["suspend", "timeout"]
        );
    }

    #[test]
    fn a_program_with_no_word_wants_each_check_and_one_with_a_word_the_checks_that_hold_it() {
        let all = Checks {
            words: Vec::new(),
            failed: 0,
        };
        assert!(all.wants("a_body_returns"));
        let some = Checks {
            words: vec!["suspend".to_owned()],
            failed: 0,
        };
        assert!(some.wants("a_body_ends_at_a_suspend"));
        assert!(!some.wants("a_body_returns"));
    }
}
