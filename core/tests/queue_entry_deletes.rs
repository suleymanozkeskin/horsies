//! Source scan: exactly one statement of the product deletes entries of
//! `perennial_attempt_queue`, the one of `perennial_end_task_run_batch`.
//!
//! A claim can mark an entry as sent alone because of its task
//! (`perennial_attempt_queue.sent_alone`), and the row of the task name counts the marked
//! entries that live (`perennial_task_names.tests_open`). The end batch settles the mark in the
//! transaction that deletes the entry. A second statement that deletes entries would lose the
//! mark: the task would wait for ever for a test that no run can pass any more, or it would
//! run alone with no end.
//!
//! What it does not see: a text that is put together from pieces, when only the whole names
//! the table beside the word that deletes.

use std::collections::BTreeSet;

use proc_macro2::{TokenStream, TokenTree};

use crate::core_crates::{baseline_sql_files, production_sources_of_the_core};

/// The table of the live attempts.
const QUEUE: &str = "perennial_attempt_queue";

/// The one function that deletes entries.
const END_BATCH: &str = "perennial_end_task_run_batch";

/// The function that settles the mark of an entry that goes on without it.
const GIVES_BACK: &str = "perennial_give_back_sent_alone";

/// The words before the name of a table that take rows out of it.
const DELETING_WORDS: [&str; 7] = [
    "delete from",
    "delete from only",
    "merge into",
    "truncate",
    "truncate table",
    "drop table",
    "drop table if exists",
];

/// The reason, for the message of each test.
const REASON: &str = "a queue entry can carry the mark of a test (sent_alone), and only \
                      perennial_end_task_run_batch settles the mark. End the run through that \
                      function, or settle the mark in the same transaction and change this test";

/// `text` with no comment of SQL. A comment that does not end takes the rest. Pure.
fn without_comments(text: &str) -> String {
    let lines: Vec<&str> = text
        .lines()
        .map(|line| line.split("--").next().unwrap_or(line))
        .collect();
    lines
        .join("\n")
        .split("/*")
        .enumerate()
        .map(|(place, part)| match (place, part.split_once("*/")) {
            (0, _) => part,
            (_, Some((_comment, rest))) => rest,
            (_, None) => "",
        })
        .collect::<Vec<&str>>()
        .join(" ")
}

/// The words of `text` in lower case, and each comma as a word, with no comment, no quotation
/// mark and no schema name `perennial`, however the text writes them. Pure.
fn words(text: &str) -> Vec<String> {
    let spaced = without_comments(text)
        .to_lowercase()
        .replace(',', " , ")
        .replace('.', " . ");
    let all: Vec<&str> = spaced
        .split(|ch: char| !(ch.is_alphanumeric() || "_.,".contains(ch)))
        .filter(|word| !word.is_empty())
        .collect();
    (0..all.len())
        .filter(|&at| {
            let is_schema = all[at] == "perennial" && all.get(at + 1) == Some(&".");
            let is_its_dot = all[at] == "." && at > 0 && all[at - 1] == "perennial";
            !is_schema && !is_its_dot
        })
        .map(|at| all[at].to_owned())
        .collect()
}

/// The place of the first name of the list of tables (`a, b, c`) that has a name at `at`. Pure.
fn start_of_the_list(words: &[String], at: usize) -> usize {
    let names_before = (1..)
        .map_while(|n: usize| at.checked_sub(2 * n))
        .take_while(|&name| words[name + 1] == ",")
        .count();
    at - 2 * names_before
}

/// How many statements of `text` take rows out of the queue. Pure.
fn deletes(text: &str) -> usize {
    let words = words(text);
    words
        .iter()
        .enumerate()
        .filter(|(_, word)| *word == QUEUE)
        .map(|(at, _)| start_of_the_list(&words, at))
        .filter(|at| {
            DELETING_WORDS.iter().any(|deleting| {
                let before: Vec<&str> = deleting.split(' ').collect();
                at.checked_sub(before.len())
                    .is_some_and(|start| words[start..*at] == before[..])
            })
        })
        .count()
}

/// Whether `text` takes the mark from an entry and does not give the test back. Pure.
fn loses_the_mark(text: &str) -> bool {
    let words = words(text);
    let clears = words
        .windows(2)
        .any(|pair| pair[0] == "sent_alone" && pair[1] == "null");
    clears && !words.iter().any(|word| word == GIVES_BACK)
}

/// Whether a string literal of `stream` is a text that `is_wrong` finds.
fn a_literal(stream: TokenStream, is_wrong: fn(&str) -> bool) -> bool {
    stream.into_iter().any(|token| match token {
        TokenTree::Group(group) => a_literal(group.stream(), is_wrong),
        TokenTree::Literal(literal) => is_wrong(&literal.to_string().replace("\\n", "\n")),
        TokenTree::Ident(_) | TokenTree::Punct(_) => false,
    })
}

/// The text of each function of the baseline, from its name on.
fn functions_of_the_baseline() -> Vec<String> {
    baseline_sql_files()
        .iter()
        .flat_map(|(_, text)| text.split("\nCREATE FUNCTION ").skip(1))
        .map(str::to_owned)
        .collect()
}

/// The name and the count of deletes of each function of the baseline that has one.
fn deleting_functions() -> Vec<(String, usize)> {
    functions_of_the_baseline()
        .iter()
        .map(|function| {
            let name = function.split('(').next().unwrap_or(function);
            (name.trim().to_owned(), deletes(function))
        })
        .filter(|(_, count)| *count > 0)
        .collect()
}

#[test]
fn one_statement_of_the_schema_deletes_queue_entries() {
    assert_eq!(
        deleting_functions(),
        [(END_BATCH.to_owned(), 1)],
        "{REASON}"
    );
    let in_the_files: usize = baseline_sql_files()
        .iter()
        .map(|(_, text)| deletes(text))
        .sum();
    assert_eq!(in_the_files, 1, "a statement outside a function: {REASON}");
}

#[test]
fn no_statement_of_the_core_deletes_queue_entries() {
    let deleting: BTreeSet<String> = production_sources_of_the_core()
        .into_iter()
        .filter(|source| a_literal(source.tokens.clone(), |text| deletes(text) > 0))
        .map(|source| source.relative)
        .collect();
    assert_eq!(deleting, BTreeSet::new(), "{REASON}");
}

#[test]
fn the_scan_finds_each_form_of_a_delete_and_no_other_statement() {
    for deleting in [
        "DELETE FROM perennial_attempt_queue q USING inp",
        "delete\n  from perennial.perennial_attempt_queue",
        "DELETE FROM ONLY perennial_attempt_queue",
        "TRUNCATE perennial_attempt_queue",
        "TRUNCATE perennial_wake_up_queue, perennial.perennial_attempt_queue",
        "TRUNCATE TABLE a, b, perennial_attempt_queue, c",
        "DROP TABLE IF EXISTS perennial_attempt_queue",
        "DELETE FROM perennial.\"perennial_attempt_queue\"",
        "DELETE FROM \"perennial\".perennial_attempt_queue",
        "DELETE FROM perennial . perennial_attempt_queue",
        "DELETE /* old entries */ FROM perennial_attempt_queue",
        "MERGE INTO perennial.perennial_attempt_queue q USING s ON true WHEN MATCHED THEN DELETE",
    ] {
        assert_eq!(deletes(deleting), 1, "{deleting}");
    }
    for other in [
        "SELECT 1 FROM perennial_attempt_queue",
        "UPDATE perennial_attempt_queue SET state = 1",
        "DELETE FROM perennial_attempt_queue_history",
        "-- DELETE FROM perennial_attempt_queue",
        "/* DELETE FROM perennial_attempt_queue */ SELECT 1",
        "DELETE FROM perennial_wake_up_queue",
        "DELETE FROM perennial_wake_up_queue w USING a, perennial_attempt_queue q",
        "SELECT 1 FROM a, perennial_attempt_queue",
    ] {
        assert_eq!(deletes(other), 0, "{other}");
    }
}

/// A statement that sets the mark to NULL gives the test back in the same text: the task would
/// wait for the test for ever otherwise.
#[test]
fn each_text_that_clears_the_mark_gives_the_test_back() {
    let functions: Vec<String> = functions_of_the_baseline()
        .iter()
        .filter(|function| loses_the_mark(function))
        .map(|function| function.split('(').next().unwrap_or(function).to_owned())
        .collect();
    assert_eq!(functions, Vec::<String>::new());
    let sources: BTreeSet<String> = production_sources_of_the_core()
        .into_iter()
        .filter(|source| a_literal(source.tokens.clone(), loses_the_mark))
        .map(|source| source.relative)
        .collect();
    assert_eq!(sources, BTreeSet::new());

    assert!(loses_the_mark(
        "UPDATE perennial_attempt_queue q SET state = 4, sent_alone = NULL"
    ));
    assert!(!loses_the_mark(
        "SELECT 1 FROM perennial_attempt_queue WHERE sent_alone IS NOT NULL"
    ));
}
