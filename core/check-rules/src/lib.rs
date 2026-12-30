//! The rule table of the client checks.
//!
//! Each code that only a client produces has one rule: a sentence that says
//! what the mistake is, a replacement hint, and, for a code of the body scan,
//! the floor list of each language. The three clients report the same text
//! because they read this one table. The Python and TypeScript catalogs hold
//! generated copies of it.
//!
//! The crate has no dependency. A rule names its code by the wire text of the
//! code, and a test of `perennial-core` pins that the table holds exactly the
//! codes of the client origin.
//!
//! A floor list is what every client refuses at least. A client may refuse
//! more forms of the same mistake only by an exact means.

#![deny(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod floors;
mod rules;

pub use floors::*;
pub use rules::RULES;

/// A language that has a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    Python,
    TypeScript,
    Rust,
}

impl Language {
    /// Every language, in the order of the clients.
    pub const ALL: [Language; 3] = [Language::Python, Language::TypeScript, Language::Rust];
}

/// One form that a body scan refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry {
    /// A call, or a member read, whose callee is written as this path. A
    /// trailing `.*` or `::*` names every member of the path.
    Path(&'static str),
    /// A form of syntax that is not a path, described in words.
    Form(&'static str),
}

/// What a language refuses for one code of the body scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Floor {
    /// The language has no such mistake, or its types make it impossible.
    NotAMistake,
    /// The language refuses these forms, at least.
    Refuses(&'static [Entry]),
}

/// The floor of each language for one code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LanguageFloors {
    pub python: Floor,
    pub typescript: Floor,
    pub rust: Floor,
}

impl LanguageFloors {
    /// The floor of `language`.
    pub const fn of(&self, language: Language) -> Floor {
        match language {
            Language::Python => self.python,
            Language::TypeScript => self.typescript,
            Language::Rust => self.rust,
        }
    }
}

/// How a code is found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Detection {
    /// The scan of the source of a body, with these floor lists.
    BodyScan(LanguageFloors),
    /// A read of the definitions, a run of a builder, a fact of the process,
    /// or a scan that resolves names and has no list of paths.
    NoFloorList,
}

/// The clients whose catalog holds the code of a rule. Every other code is in all three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clients {
    /// The code is in the catalog of every client.
    All,
    /// The code is only in the catalogs of these clients.
    Only(&'static [Language]),
}

impl Clients {
    /// `true` when the catalog of `language` holds the code.
    pub const fn includes(self, language: Language) -> bool {
        match self {
            Self::All => true,
            Self::Only(languages) => {
                let mut index = 0;
                while index < languages.len() {
                    if matches!(
                        (languages[index], language),
                        (Language::Python, Language::Python)
                            | (Language::TypeScript, Language::TypeScript)
                            | (Language::Rust, Language::Rust)
                    ) {
                        return true;
                    }
                    index += 1;
                }
                false
            }
        }
    }
}

/// What to write instead of the mistake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hint {
    /// The replacement, in one phrase.
    Replace(&'static str),
    /// The mistake has no single replacement.
    NoReplacement,
}

/// The rule of one client check code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rule {
    /// The wire text of the code.
    pub code: &'static str,
    /// What the mistake is, in one sentence that holds for every language.
    pub text: &'static str,
    pub hint: Hint,
    pub detection: Detection,
    /// Which clients' catalogs hold `code`.
    pub clients: Clients,
}

/// The rule of the code with the wire text `code`, if the table has it.
pub fn rule_of(code: &str) -> Option<&'static Rule> {
    RULES.iter().find(|rule| rule.code == code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_code_has_one_rule() {
        let mut codes: Vec<&str> = RULES.iter().map(|rule| rule.code).collect();
        codes.sort_unstable();
        let twice: Vec<&str> = codes
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
            .collect();
        assert!(twice.is_empty(), "codes with more than one rule: {twice:?}");
    }

    #[test]
    fn every_rule_text_is_one_sentence_and_not_empty() {
        for rule in RULES {
            assert!(!rule.text.is_empty(), "{}", rule.code);
            assert!(rule.text.ends_with('.'), "{}", rule.code);
        }
    }

    #[test]
    fn a_body_scan_rule_has_a_floor_in_at_least_one_language() {
        for rule in RULES {
            if let Detection::BodyScan(floors) = rule.detection {
                let listed = Language::ALL
                    .iter()
                    .any(|language| matches!(floors.of(*language), Floor::Refuses(entries) if !entries.is_empty()));
                assert!(listed, "{}", rule.code);
            }
        }
    }

    #[test]
    fn a_rule_is_found_by_its_code() {
        assert!(rule_of("DURABLE_BODY_READS_CLOCK").is_some());
        assert!(rule_of("NAME_INVALID").is_none());
    }

    #[test]
    fn the_client_only_codes_are_in_the_catalog_of_their_clients_only() {
        let names = |code: &str| {
            let rule = rule_of(code).expect("the rule exists");
            Language::ALL
                .iter()
                .copied()
                .filter(|language| rule.clients.includes(*language))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names("BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND"),
            vec![Language::Rust]
        );
        assert_eq!(names("PANIC_STRATEGY_IS_ABORT"), vec![Language::Rust]);
        assert_eq!(
            names("SCHEDULE_OPTION_NOT_FOR_TARGET"),
            vec![Language::Rust]
        );
        assert_eq!(
            names("OUTCOME_DISCARDED_WITHOUT_IGNORE"),
            vec![Language::Python]
        );
        assert_eq!(names("DECLARED_ERROR_IS_FINAL"), vec![Language::Python]);
        assert_eq!(names("NODE_INPUT_TYPE_MISMATCH"), vec![Language::Python]);
        assert_eq!(names("TYPE_CANNOT_CROSS_WIRE"), vec![Language::Python]);
        assert_eq!(
            names("DURABLE_BODY_READS_CLOCK"),
            vec![Language::Python, Language::TypeScript]
        );
        assert_eq!(
            names("BODY_SCAN_BOUND_REACHED"),
            vec![Language::Python, Language::TypeScript, Language::Rust]
        );
    }
}
