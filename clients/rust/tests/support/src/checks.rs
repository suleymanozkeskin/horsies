//! The checks of a test program that runs with no test harness (`harness = false`): such a program is also a worker or
//! a child process, so its `main` cannot belong to the harness.
//!
//! The program prints each result as the harness prints it, and takes the words of the command line as the harness
//! takes them: it runs the checks whose name holds one of them, and leaves out those whose name holds a word after
//! `--skip`. With `--exact` a word is a whole name. With `--list` the program prints the names and runs no check. With
//! `--ignored` it selects no check, for a program of `Checks` has no ignored check. The other options of the harness
//! change nothing.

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
    match_of: MatchOf,
    mode: Mode,
    ignored: Ignored,
}

/// How a word selects a check.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum MatchOf {
    #[default]
    PartOfTheName,
    /// `--exact`.
    WholeName,
}

/// What the program does with the checks that the words select.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Mode {
    #[default]
    Run,
    /// `--list`: it prints their names.
    List,
}

/// Whether the command line asks only for ignored checks. A program of `Checks` has none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Ignored {
    #[default]
    Any,
    /// `--ignored`: only ignored checks, so none.
    Only,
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

    /// Whether the command line asks for a run of the check `name`. With `--list` it asks for no run: this prints the
    /// name of a check that the words select, as the harness prints it.
    pub fn wants(&self, name: &str) -> bool {
        match (self.selects(name), self.words.mode) {
            (false, Mode::Run | Mode::List) => false,
            (true, Mode::Run) => true,
            (true, Mode::List) => {
                println!("{name}: test");
                false
            }
        }
    }

    /// Whether the words of the command line select the check `name`. Pure.
    fn selects(&self, name: &str) -> bool {
        let Words {
            wanted,
            skipped,
            match_of,
            mode: _,
            ignored,
        } = &self.words;
        let holds = |word: &String| match match_of {
            MatchOf::PartOfTheName => name.contains(word.as_str()),
            MatchOf::WholeName => name == word,
        };
        match ignored {
            Ignored::Only => false,
            Ignored::Any => {
                (wanted.is_empty() || wanted.iter().any(holds)) && !skipped.iter().any(holds)
            }
        }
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
        let Checks {
            words,
            passed,
            failed,
        } = self;
        if words.mode == Mode::List {
            return;
        }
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
            "--exact" => words.match_of = MatchOf::WholeName,
            "--list" => words.mode = Mode::List,
            "--ignored" => words.ignored = Ignored::Only,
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
    fn with_exact_a_word_is_a_whole_name() {
        assert!(!checks("--exact suspend").wants("a_body_ends_at_a_suspend"));
        assert!(checks("--exact a_body_returns").wants("a_body_returns"));
        assert!(checks("--exact --skip a_body").wants("a_body_returns"));
    }

    #[test]
    fn with_list_no_check_runs() {
        let mut checks = checks("--list a_body");
        assert!(checks.selects("a_body_returns"));
        checks.run("a_body_returns", || panic!("the check ran"));
        assert_eq!((checks.passed, checks.failed), (0, 0));
        checks.finish();
    }

    #[test]
    fn with_ignored_no_check_is_selected() {
        let mut listed = checks("--list --ignored");
        assert!(!listed.selects("a_body_returns"));
        listed.run("a_body_returns", || panic!("the check ran"));
        assert_eq!((listed.passed, listed.failed), (0, 0));
        listed.finish();
        assert!(!checks("--ignored").wants("a_body_returns"));
        assert!(checks("--include-ignored").wants("a_body_returns"));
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
