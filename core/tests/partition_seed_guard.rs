//! A seed of test code into a partitioned table at an ID or position other
//! than the database clock goes through a guard of
//! `src/test_support/partitions.rs` (`covered_task_range`,
//! `covered_workflow_range`, `covered_feed_leaf`), which creates the covering
//! partition range or leaf first. Without the guard such a seed fails with
//! SQLSTATE 23514 only when its test crosses a partition boundary; this scan
//! fails it deterministically on every run.
//!
//! The scan lexes each active `.rs` file reached from `src/lib.rs` plus
//! `tests/*.rs` into token trees (`proc-macro2`). Test code is every file
//! under `tests/`, every item under `#[cfg(test)]` or `#[cfg(all(test, ..))]`,
//! and every module file that the active module tree reaches through such an
//! item. In test code each string literal is read as SQL, with `{NAME}`
//! replaced by the text of the string constant `NAME` of the crate; the body
//! of a dollar-quoted string in it is read as SQL too. A write is
//! `INSERT INTO <table> (<columns>) VALUES (..) | SELECT ..`, or
//! `UPDATE <table> SET ..` that sets the partition key, on any of the 15
//! partitioned tables or their child partitions:
//!
//! - Task family (`covered_task_range`, `CoveredTaskRange`; a workflow range covers
//!   these tables too, for the task runs of a workflow class: `covered_workflow_range`,
//!   `CoveredWorkflowRange`):
//!   - `perennial_task_runs`: key `id`
//!   - `perennial_task_run_ends`, `perennial_task_run_superseded_attempts`,
//!     `perennial_task_run_output`, `perennial_task_run_published_values`,
//!     `perennial_attempt_drain_releases`:
//!     key `task_run_id`
//! - Workflow family (`covered_workflow_range`, `CoveredWorkflowRange`):
//!   - `perennial_workflow_runs`: key `id`
//!   - `perennial_workflow_run_steps`, `perennial_workflow_run_step_outcomes`,
//!     `perennial_workflow_run_signals`, `perennial_workflow_run_signal_replies`,
//!     `perennial_workflow_run_published_values`, `perennial_workflow_run_wake_ups`,
//!     `perennial_workflow_run_events`: key `workflow_run_id`
//! - Feed family (`covered_feed_leaf`, `CoveredFeedLeaf`):
//!   - `perennial_feed_events`: key `position`
//!
//! A key value is the database clock when it is a zero-argument call to
//! `uuidv7()`, `perennial_now()`, `now()`, `statement_timestamp()`,
//! `transaction_timestamp()`, `clock_timestamp()`, or
//! `perennial_clock_timestamp()`, or `CURRENT_TIMESTAMP`, `NULL`, or a `CASE`
//! whose results are all of these. Any other key value (a parameter,
//! `uuidv7(interval ...)`, arithmetic on the clock, a literal position, a
//! column) requires a guard. The function that holds the literal, or, for the
//! literal of a `const` or `static` item, every function of its file that
//! names the item, must name a guard of the table's family
//! ([`Family::guards`]). A write into a partitioned table that the scan cannot
//! read (no column list, a tuple `SET`, `COPY`, `MERGE`, a table name that is
//! an unresolved placeholder) is a finding too. [`GUARD_FILE`],
//! [`SCAN_FILE`], the fixtures of [`OTHER_GUARD_FILES`], and the embedded SQL
//! verification suites under [`SQL_TESTS_DIR`] are excluded.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use crate::core_crates::{core_crates, CoreCrate};

/// The deepest directory level under `src/` or `tests/` that the file walk
/// enters.
const MAX_DIRECTORY_DEPTH: usize = 16;
/// The deepest nesting of token trees that the walk enters.
const MAX_TREE_DEPTH: usize = 256;
/// The deepest nesting of dollar-quoted SQL bodies that the reader enters.
const MAX_SQL_NESTING: usize = 8;
/// The most module files that the module tree may reach.
const MAX_MODULE_FILES: usize = 4_096;

/// The file of the partition guards, relative to the crate.
const GUARD_FILE: &str = "src/test_support/partitions.rs";

/// This file, relative to the crate: its planted seeds are test data.
const SCAN_FILE: &str = "tests/partition_seed_guard.rs";

/// Embedded SQL schema verification suites that provision their own leaves.
const SQL_TESTS_DIR: &str = "src/sql_tests/";

/// Other guard suites, relative to the crate: their SQL fixtures are text
/// data that the guard reads, and no test runs them against a database.
const OTHER_GUARD_FILES: [&str; 2] = [
    "tests/leaf_lock_order.rs",
    "tests/workflow_run_state_writers.rs",
];

/// Zero-argument functions that yield the current database clock or a current
/// clock-derived UUIDv7, lower case. Calls with arguments (such as
/// `uuidv7(interval '-1 hour')`) are NOT clock expressions and require a guard.
const CLOCK_FUNCTIONS: [&str; 7] = [
    "uuidv7",
    "perennial_now",
    "now",
    "statement_timestamp",
    "transaction_timestamp",
    "clock_timestamp",
    "perennial_clock_timestamp",
];

/// A partitioned family of tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    /// Task fact tables partitioned by retention class and UUIDv7 ID range.
    Task,
    /// Workflow fact tables partitioned by retention class and UUIDv7 ID range.
    Workflow,
    /// Event feed table partitioned by range on `position`.
    Feed,
}

impl Family {
    /// Short family name for tally reporting.
    fn label(self) -> &'static str {
        match self {
            Family::Task => "task",
            Family::Workflow => "workflow",
            Family::Feed => "feed",
        }
    }

    /// The names that show a function goes through the family's guard: the
    /// guard function and the type that only the guard constructs.
    fn guards(self) -> &'static [&'static str] {
        match self {
            // A workflow range covers the six task fact tables too (`covered_workflow_range`), so a
            // task run of a workflow retention class (a step task run) is seeded under it.
            Family::Task => &[
                "covered_task_range",
                "CoveredTaskRange",
                "covered_workflow_range",
                "CoveredWorkflowRange",
            ],
            Family::Workflow => &["covered_workflow_range", "CoveredWorkflowRange"],
            Family::Feed => &["covered_feed_leaf", "CoveredFeedLeaf"],
        }
    }
}

/// Specification of one partitioned parent table and its partition key column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionedTable {
    parent: &'static str,
    family: Family,
    key: &'static str,
}

/// All 15 partitioned tables in the 0.9.0 schema: 6 task fact tables,
/// 8 workflow fact tables, and 1 event feed table.
const PARTITIONED_TABLES: [PartitionedTable; 15] = [
    // Task family (6 tables)
    PartitionedTable {
        parent: "perennial_task_runs",
        family: Family::Task,
        key: "id",
    },
    PartitionedTable {
        parent: "perennial_task_run_ends",
        family: Family::Task,
        key: "task_run_id",
    },
    PartitionedTable {
        parent: "perennial_task_run_superseded_attempts",
        family: Family::Task,
        key: "task_run_id",
    },
    PartitionedTable {
        parent: "perennial_task_run_output",
        family: Family::Task,
        key: "task_run_id",
    },
    PartitionedTable {
        parent: "perennial_task_run_published_values",
        family: Family::Task,
        key: "task_run_id",
    },
    PartitionedTable {
        parent: "perennial_attempt_drain_releases",
        family: Family::Task,
        key: "task_run_id",
    },
    // Workflow family (8 tables)
    PartitionedTable {
        parent: "perennial_workflow_runs",
        family: Family::Workflow,
        key: "id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_steps",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_step_outcomes",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_signals",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_signal_replies",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_published_values",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_wake_ups",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    PartitionedTable {
        parent: "perennial_workflow_run_events",
        family: Family::Workflow,
        key: "workflow_run_id",
    },
    // Feed family (1 table)
    PartitionedTable {
        parent: "perennial_feed_events",
        family: Family::Feed,
        key: "position",
    },
];

impl PartitionedTable {
    /// Resolve `name` (lower case, unqualified) to its partitioned table
    /// specification if it is one of the 15 parents or a child partition
    /// (`<parent>_*`). All 15 parent names are prefix-free with respect to
    /// each other and to every unpartitioned table in the schema.
    fn of_name(name: &str) -> Option<PartitionedTable> {
        PARTITIONED_TABLES.iter().copied().find(|entry| {
            name == entry.parent
                || name
                    .strip_prefix(entry.parent)
                    .is_some_and(|rest| rest.starts_with('_'))
        })
    }
}

// ---------------------------------------------------------------- SQL

/// One token of SQL text.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlToken {
    /// A keyword or an identifier, lower case; a quoted identifier as written.
    Word(String),
    /// `(`, `)`, `,`, `;`, `.` or `=`.
    Punct(char),
    /// Any other operator, a number, a parameter `$n`, a string constant or a
    /// `{..}` placeholder left by the substitution: text that is no clock.
    Other(String),
}

/// What a write sets its key to.
#[derive(Debug, Clone, PartialEq, Eq)]
enum KeyValue {
    /// The database clock, or `NULL`.
    Clock,
    /// Any other value, as its SQL text.
    Instant(String),
}

/// One write into a table of a partitioned family.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlWrite {
    /// The write sets the key to each of `values` (one per row of `VALUES`).
    Keyed {
        table: String,
        spec: PartitionedTable,
        values: Vec<KeyValue>,
    },
    /// The scan cannot read the key of the write.
    Unreadable { table: String, cause: &'static str },
}

/// The tokens of `text`; the tokens of each dollar-quoted body go to
/// `bodies`. Comments are left out.
fn sql_tokens(text: &str, bodies: &mut Vec<String>) -> Vec<SqlToken> {
    let characters: Vec<char> = text.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        let rest = &characters[index..];
        index += match character {
            _ if character.is_whitespace() => 1,
            '-' if rest.get(1) == Some(&'-') => line_end(rest),
            '/' if rest.get(1) == Some(&'*') => block_comment_end(rest),
            '\'' => quoted_end(rest, '\'', &mut tokens),
            '"' => quoted_identifier_end(rest, &mut tokens),
            '$' => dollar_end(rest, &mut tokens, bodies),
            '{' => placeholder_end(rest, &mut tokens),
            '(' | ')' | ',' | ';' | '.' | '=' => {
                tokens.push(SqlToken::Punct(character));
                1
            }
            _ if character.is_alphanumeric() || character == '_' => word_end(rest, &mut tokens),
            _ => {
                tokens.push(SqlToken::Other(character.to_string()));
                1
            }
        };
    }
    tokens
}

fn line_end(rest: &[char]) -> usize {
    rest.iter()
        .position(|character| *character == '\n')
        .unwrap_or(rest.len())
}

fn block_comment_end(rest: &[char]) -> usize {
    rest.windows(2)
        .skip(2)
        .position(|pair| pair == ['*', '/'])
        .map_or(rest.len(), |position| position + 4)
}

/// A string constant: `''` inside it is a quote. Pushes it as `Other`.
fn quoted_end(rest: &[char], quote: char, tokens: &mut Vec<SqlToken>) -> usize {
    let mut index = 1;
    while index < rest.len() {
        match (rest[index] == quote, rest.get(index + 1) == Some(&quote)) {
            (true, true) => index += 2,
            (true, false) => break,
            (false, _) => index += 1,
        }
    }
    let end = (index + 1).min(rest.len());
    tokens.push(SqlToken::Other(rest[..end].iter().collect()));
    end
}

/// A quoted identifier: pushed as a `Word` with its text as written.
fn quoted_identifier_end(rest: &[char], tokens: &mut Vec<SqlToken>) -> usize {
    let close = rest[1..]
        .iter()
        .position(|character| *character == '"')
        .map_or(rest.len(), |position| position + 2);
    let name: String = rest[1..close.saturating_sub(1).max(1)].iter().collect();
    tokens.push(SqlToken::Word(name));
    close
}

/// A parameter `$n` (pushed as `Other`), or a dollar-quoted string
/// `$tag$..$tag$` whose body goes to `bodies`.
fn dollar_end(rest: &[char], tokens: &mut Vec<SqlToken>, bodies: &mut Vec<String>) -> usize {
    let tag_length = rest[1..]
        .iter()
        .position(|character| !(character.is_alphanumeric() || *character == '_'))
        .unwrap_or(rest.len() - 1);
    let tag_end = 1 + tag_length;
    let opens_quote = rest.get(tag_end) == Some(&'$')
        && rest[1..tag_end]
            .first()
            .is_none_or(|first| !first.is_ascii_digit());
    if !opens_quote {
        tokens.push(SqlToken::Other(rest[..tag_end].iter().collect()));
        return tag_end;
    }
    let delimiter: Vec<char> = rest[..=tag_end].to_vec();
    let body_start = tag_end + 1;
    let body_length = rest[body_start..]
        .windows(delimiter.len())
        .position(|window| window == delimiter.as_slice())
        .unwrap_or(rest.len() - body_start);
    bodies.push(rest[body_start..body_start + body_length].iter().collect());
    tokens.push(SqlToken::Other("$$".to_owned()));
    (body_start + body_length + delimiter.len()).min(rest.len())
}

/// A `{..}` placeholder of a format string that the substitution left:
/// pushed as one `Other` token with its braces.
fn placeholder_end(rest: &[char], tokens: &mut Vec<SqlToken>) -> usize {
    let end = rest
        .iter()
        .position(|character| *character == '}')
        .map_or(1, |position| position + 1);
    tokens.push(SqlToken::Other(rest[..end].iter().collect()));
    end
}

fn word_end(rest: &[char], tokens: &mut Vec<SqlToken>) -> usize {
    let length = rest
        .iter()
        .position(|character| !(character.is_alphanumeric() || *character == '_'))
        .unwrap_or(rest.len());
    tokens.push(SqlToken::Word(
        rest[..length].iter().collect::<String>().to_lowercase(),
    ));
    length
}

fn is_word(token: Option<&SqlToken>, word: &str) -> bool {
    matches!(token, Some(SqlToken::Word(text)) if text == word)
}

fn is_punct(token: Option<&SqlToken>, punct: char) -> bool {
    matches!(token, Some(SqlToken::Punct(character)) if *character == punct)
}

/// The writes into partitioned tables of the SQL `text`, with those of its
/// dollar-quoted bodies.
fn sql_writes(text: &str, nesting: usize) -> Vec<SqlWrite> {
    assert!(
        nesting <= MAX_SQL_NESTING,
        "dollar-quoted SQL nests deeper than {MAX_SQL_NESTING} levels"
    );
    let mut bodies = Vec::new();
    let tokens = sql_tokens(text, &mut bodies);
    let mut writes = Vec::new();
    for index in 0..tokens.len() {
        let write = match &tokens[index] {
            SqlToken::Word(word) if word == "insert" && is_word(tokens.get(index + 1), "into") => {
                insert_write(&tokens, index + 2)
            }
            SqlToken::Word(word) if word == "update" => update_write(&tokens, index + 1),
            SqlToken::Word(word) if word == "copy" || word == "merge" => {
                other_write(&tokens, index + 1)
            }
            _ => None,
        };
        writes.extend(write);
    }
    for body in bodies {
        writes.extend(sql_writes(&body, nesting + 1));
    }
    writes
}

/// The table named at `index` (`name` or `schema.name`), its partitioned table
/// specification, and the index after it. A placeholder in place of the name
/// yields its text and no specification.
fn table_at(
    tokens: &[SqlToken],
    index: usize,
) -> Option<(String, Option<PartitionedTable>, usize)> {
    match (tokens.get(index), is_punct(tokens.get(index + 1), '.')) {
        (Some(SqlToken::Word(_)), true) => table_at(tokens, index + 2),
        (Some(SqlToken::Word(name)), false) => {
            Some((name.clone(), PartitionedTable::of_name(name), index + 1))
        }
        (Some(SqlToken::Other(text)), _) if text.starts_with('{') => {
            Some((text.clone(), None, index + 1))
        }
        _ => None,
    }
}

/// `COPY <table>` and `MERGE INTO <table>`: unreadable for a partitioned table.
fn other_write(tokens: &[SqlToken], index: usize) -> Option<SqlWrite> {
    let start = if is_word(tokens.get(index), "into") {
        index + 1
    } else {
        index
    };
    let (table, spec, _) = table_at(tokens, start)?;
    spec.map(|_| SqlWrite::Unreadable {
        table,
        cause: "COPY and MERGE seeds cannot be read",
    })
}

/// The index of the token that closes the parenthesis at `open`.
fn closing(tokens: &[SqlToken], open: usize) -> Option<usize> {
    let mut depth = 0_usize;
    for (offset, token) in tokens[open..].iter().enumerate() {
        match token {
            SqlToken::Punct('(') => depth += 1,
            SqlToken::Punct(')') => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(open + offset);
                }
            }
            _ => {}
        }
    }
    None
}

/// `tokens` split at its commas outside parentheses.
fn split_commas(tokens: &[SqlToken]) -> Vec<&[SqlToken]> {
    let mut parts = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    for (index, token) in tokens.iter().enumerate() {
        match token {
            SqlToken::Punct('(') => depth += 1,
            SqlToken::Punct(')') => depth = depth.saturating_sub(1),
            SqlToken::Punct(',') if depth == 0 => {
                parts.push(&tokens[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&tokens[start..]);
    parts
}

/// The index of the first token from `start` on, outside parentheses, that
/// is one of `words` or the punctuation `;`, else the end.
fn stop_at(tokens: &[SqlToken], start: usize, words: &[&str]) -> usize {
    let mut depth = 0_usize;
    for (offset, token) in tokens[start..].iter().enumerate() {
        match token {
            SqlToken::Punct('(') => depth += 1,
            SqlToken::Punct(')') if depth == 0 => return start + offset,
            SqlToken::Punct(')') => depth -= 1,
            SqlToken::Punct(';') if depth == 0 => return start + offset,
            SqlToken::Word(word) if depth == 0 && words.contains(&word.as_str()) => {
                return start + offset;
            }
            _ => {}
        }
    }
    tokens.len()
}

/// The write of `INSERT INTO` whose table starts at `index`.
fn insert_write(tokens: &[SqlToken], index: usize) -> Option<SqlWrite> {
    let (table, spec, mut next) = table_at(tokens, index)?;
    let unreadable = |cause| SqlWrite::Unreadable {
        table: table.clone(),
        cause,
    };
    let Some(spec) = spec else {
        return table
            .starts_with('{')
            .then(|| unreadable("the table name is a placeholder that names no constant"));
    };
    if is_word(tokens.get(next), "as") {
        next += 2;
    }
    match (tokens.get(next), is_punct(tokens.get(next), '(')) {
        (None, _) => return None,
        (Some(_), false) => return Some(unreadable("an INSERT without a column list")),
        (Some(_), true) => {}
    }
    let close = closing(tokens, next)?;
    let columns = split_commas(&tokens[next + 1..close]);
    let Some(position) = columns
        .iter()
        .position(|column| matches!(column, [SqlToken::Word(name)] if name == spec.key))
    else {
        return Some(unreadable("an INSERT whose column list has no key"));
    };
    let rows = match tokens.get(close + 1) {
        Some(SqlToken::Word(word)) if word == "values" => values_rows(tokens, close + 2),
        Some(SqlToken::Word(word)) if word == "select" => vec![select_list(tokens, close + 2)],
        _ => return Some(unreadable("an INSERT that is neither VALUES nor SELECT")),
    };
    let values: Option<Vec<KeyValue>> = rows
        .iter()
        .map(|row| row.get(position).map(|value| key_value(value)))
        .collect();
    Some(match values {
        Some(values) => SqlWrite::Keyed {
            table,
            spec,
            values,
        },
        None => unreadable("a row has fewer values than columns"),
    })
}

/// The rows of `VALUES (..), (..)` from `index` on.
fn values_rows(tokens: &[SqlToken], mut index: usize) -> Vec<Vec<&[SqlToken]>> {
    let mut rows = Vec::new();
    while let Some(close) = is_punct(tokens.get(index), '(')
        .then(|| closing(tokens, index))
        .flatten()
    {
        rows.push(split_commas(&tokens[index + 1..close]));
        index = close + 1;
        match is_punct(tokens.get(index), ',') {
            true => index += 1,
            false => break,
        }
    }
    rows
}

/// The output expressions of a `SELECT` list from `index` on.
fn select_list(tokens: &[SqlToken], index: usize) -> Vec<&[SqlToken]> {
    let start = if is_word(tokens.get(index), "distinct") {
        index + 1
    } else {
        index
    };
    let end = stop_at(
        tokens,
        start,
        &[
            "from",
            "where",
            "union",
            "returning",
            "on",
            "group",
            "order",
            "limit",
        ],
    );
    split_commas(&tokens[start..end])
}

/// The write of the `UPDATE` keyword at `index - 1`, when it starts an
/// `UPDATE <table> [[AS] alias] SET` statement on a partitioned table.
fn update_write(tokens: &[SqlToken], index: usize) -> Option<SqlWrite> {
    let start = if is_word(tokens.get(index), "only") {
        index + 1
    } else {
        index
    };
    let (table, spec, mut next) = table_at(tokens, start)?;
    let unreadable = |cause| SqlWrite::Unreadable {
        table: table.clone(),
        cause,
    };
    let Some(spec) = spec else {
        let names_a_statement = table.starts_with('{') && is_word(tokens.get(next), "set");
        return names_a_statement
            .then(|| unreadable("the table name is a placeholder that names no constant"));
    };
    if is_word(tokens.get(next), "as") {
        next += 1;
    }
    if !is_word(tokens.get(next), "set") {
        next += 1;
    }
    if !is_word(tokens.get(next), "set") {
        return Some(unreadable(
            "an UPDATE of a partitioned table that the scan cannot read",
        ));
    }
    if is_punct(tokens.get(next + 1), '(') {
        return Some(unreadable("an UPDATE that sets a tuple"));
    }
    let end = stop_at(tokens, next + 1, &["from", "where", "returning"]);
    let values: Vec<KeyValue> = split_commas(&tokens[next + 1..end])
        .into_iter()
        .filter_map(|assignment| match assignment {
            [SqlToken::Word(column), SqlToken::Punct('='), value @ ..] if column == spec.key => {
                Some(key_value(value))
            }
            _ => None,
        })
        .collect();
    (!values.is_empty()).then_some(SqlWrite::Keyed {
        table,
        spec,
        values,
    })
}

/// What the key expression `value` is.
fn key_value(value: &[SqlToken]) -> KeyValue {
    match is_clock(value) {
        true => KeyValue::Clock,
        false => KeyValue::Instant(sql_text(value)),
    }
}

fn sql_text(tokens: &[SqlToken]) -> String {
    tokens
        .iter()
        .map(|token| match token {
            SqlToken::Word(text) | SqlToken::Other(text) => text.clone(),
            SqlToken::Punct(character) => character.to_string(),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Whether `value` is the database clock or `NULL`: a zero-argument clock
/// function, `CURRENT_TIMESTAMP`, `NULL`, or a `CASE` whose results all are,
/// optionally wrapped in parentheses.
fn is_clock(value: &[SqlToken]) -> bool {
    match value {
        [SqlToken::Punct('('), inner @ .., SqlToken::Punct(')')]
            if closing(value, 0) == Some(value.len() - 1) =>
        {
            is_clock(inner)
        }
        [SqlToken::Word(word)] => word == "current_timestamp" || word == "null",
        [SqlToken::Word(function), SqlToken::Punct('('), SqlToken::Punct(')')] => {
            CLOCK_FUNCTIONS.contains(&function.as_str())
        }
        [SqlToken::Word(case), .., SqlToken::Word(end)] if case == "case" && end == "end" => {
            let results = case_results(&value[1..value.len() - 1]);
            !results.is_empty() && results.iter().all(|result| is_clock(result))
        }
        _ => false,
    }
}

/// The result expressions of the inside of a `CASE .. END`: each after
/// `THEN` and after `ELSE`. A `CASE` without `ELSE` also yields `NULL`,
/// which is not an arbitrary instant.
fn case_results(inside: &[SqlToken]) -> Vec<&[SqlToken]> {
    let mut results = Vec::new();
    let mut index = 0;
    while index < inside.len() {
        let after = index + 1;
        match &inside[index] {
            SqlToken::Word(word) if word == "then" || word == "else" => {
                let end = stop_at(inside, after, &["when", "else"]);
                results.push(&inside[after..end]);
                index = end;
            }
            _ => index = stop_at(inside, after, &["then", "else"]),
        }
    }
    results
}

// ---------------------------------------------------------------- Rust

/// What holds a string literal.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Holder {
    /// The function of this index in [`SourceFile::functions`].
    Function(usize),
    /// The `const` or `static` item of this name.
    Item(String),
    /// Neither: an attribute, a module-level macro call.
    Other,
}

/// One string literal of test code.
#[derive(Debug)]
struct StringLiteral {
    line: usize,
    text: String,
    holder: Holder,
}

/// One function: the names in its signature and body, and the `{NAME}`
/// captures of its string literals.
#[derive(Debug, Default)]
struct Function {
    names: BTreeSet<String>,
}

/// A module declared `mod name;` in a file.
#[derive(Debug)]
struct ModuleDeclaration {
    /// The inline modules around the declaration, outermost first.
    inline_path: Vec<String>,
    name: String,
    /// The value of a `#[path = ".."]` attribute.
    path_attribute: Option<String>,
    /// The declaration compiles only under `cfg(test)`.
    test: bool,
}

/// What the scan reads of one file.
#[derive(Debug, Default)]
struct SourceFile {
    literals: Vec<StringLiteral>,
    functions: Vec<Function>,
    /// Each `const` or `static` item whose value is one string literal.
    string_items: Vec<(String, String)>,
    modules: Vec<ModuleDeclaration>,
}

/// Where the walk is.
#[derive(Debug, Clone, Default)]
struct Context {
    test: bool,
    function: Option<usize>,
    item: Option<String>,
    inline_path: Vec<String>,
}

fn decoded_string(literal: &proc_macro2::Literal) -> Option<String> {
    match syn::Lit::new(literal.clone()) {
        syn::Lit::Str(text) => Some(text.value()),
        _ => None,
    }
}

/// Whether the attribute group `#[..]` is `cfg(test)`, `cfg(all(test, ..))`, or the
/// gate `cfg(any(test, feature = "test-support"))` of a fixture that is open to the
/// tests of another crate.
fn is_cfg_test(attribute: &proc_macro2::Group) -> bool {
    let tokens: Vec<TokenTree> = attribute.stream().into_iter().collect();
    let [TokenTree::Ident(cfg), TokenTree::Group(condition)] = tokens.as_slice() else {
        return false;
    };
    let inner: Vec<TokenTree> = condition.stream().into_iter().collect();
    let names_test = |tree: &TokenTree| matches!(tree, TokenTree::Ident(name) if name == "test");
    *cfg == "cfg"
        && match inner.as_slice() {
            [single] => names_test(single),
            [TokenTree::Ident(all), TokenTree::Group(terms)] if all == "all" => {
                terms.stream().into_iter().any(|tree| names_test(&tree))
            }
            [TokenTree::Ident(any), TokenTree::Group(terms)] if any == "any" => {
                let compact: String = terms.stream().to_string().split_whitespace().collect();
                compact == "test,feature=\"test-support\""
            }
            _ => false,
        }
}

/// The value of a `path = ".."` attribute group.
fn path_attribute(attribute: &proc_macro2::Group) -> Option<String> {
    let tokens: Vec<TokenTree> = attribute.stream().into_iter().collect();
    match tokens.as_slice() {
        [TokenTree::Ident(path), TokenTree::Punct(equals), TokenTree::Literal(value)]
            if path == "path" && equals.as_char() == '=' =>
        {
            decoded_string(value)
        }
        _ => None,
    }
}

/// The index of the first brace group or `;` after `start` on this level:
/// the end of the item that starts at `start`.
fn item_end(tokens: &[TokenTree], start: usize) -> Option<usize> {
    tokens[start..]
        .iter()
        .position(|tree| match tree {
            TokenTree::Group(group) => group.delimiter() == Delimiter::Brace,
            TokenTree::Punct(punct) => punct.as_char() == ';',
            _ => false,
        })
        .map(|offset| start + offset)
}

/// Every identifier in `tokens` and in the groups in them, and every
/// `{NAME}` capture of their string literals.
fn names_in(tokens: &[TokenTree], names: &mut BTreeSet<String>, depth: usize) {
    assert!(
        depth <= MAX_TREE_DEPTH,
        "token trees nest deeper than {MAX_TREE_DEPTH} levels"
    );
    for tree in tokens {
        match tree {
            TokenTree::Ident(name) => {
                names.insert(name.to_string());
            }
            TokenTree::Group(group) => {
                let inner: Vec<TokenTree> = group.stream().into_iter().collect();
                names_in(&inner, names, depth + 1);
            }
            TokenTree::Literal(literal) => {
                names.extend(
                    decoded_string(literal)
                        .iter()
                        .flat_map(|text| captures(text)),
                );
            }
            TokenTree::Punct(_) => {}
        }
    }
}

/// The `{NAME}` captures of a format string: `NAME` is an upper-case
/// identifier.
fn captures(text: &str) -> Vec<String> {
    text.split('{')
        .skip(1)
        .filter_map(|after| after.split_once('}'))
        .map(|(name, _)| name.to_owned())
        .filter(|name| {
            !name.is_empty()
                && name.chars().all(|character| {
                    character.is_ascii_uppercase() || character.is_ascii_digit() || character == '_'
                })
        })
        .collect()
}

/// Walks one level of token trees: records the literals, functions,
/// string items and module declarations of `file`.
fn walk(tokens: &[TokenTree], context: &Context, file: &mut SourceFile, depth: usize) {
    assert!(
        depth <= MAX_TREE_DEPTH,
        "token trees nest deeper than {MAX_TREE_DEPTH} levels"
    );
    let mut context = context.clone();
    let mut pending_test = false;
    let mut pending_path = None;
    let mut index = 0;
    while index < tokens.len() {
        if let Some((attribute, next)) = attribute_at(tokens, index) {
            match (attribute.inner, is_cfg_test(&attribute.group)) {
                (true, true) => context.test = true,
                (false, true) => pending_test = true,
                (_, false) => pending_path = path_attribute(&attribute.group).or(pending_path),
            }
            index = next;
            continue;
        }
        let item_context = Context {
            test: context.test || pending_test,
            ..context.clone()
        };
        let next = match item_at(tokens, index) {
            Some(Item::Function(name_index)) => {
                function_item(tokens, index, name_index, &item_context, file, depth)
            }
            Some(Item::Value(name)) => value_item(tokens, index, name, &item_context, file, depth),
            Some(Item::Module(name)) => module_item(
                tokens,
                index,
                name,
                pending_path.take(),
                &item_context,
                file,
                depth,
            ),
            None => other_tree(tokens, index, &item_context, pending_test, file, depth),
        };
        pending_test = pending_test && !next.ends_item;
        index = next.index;
    }
}

/// An attribute `#[..]` or `#![..]` at an index.
struct Attribute {
    group: proc_macro2::Group,
    inner: bool,
}

/// The attribute at `index` and the index after it.
fn attribute_at(tokens: &[TokenTree], index: usize) -> Option<(Attribute, usize)> {
    let TokenTree::Punct(hash) = &tokens[index] else {
        return None;
    };
    if hash.as_char() != '#' {
        return None;
    }
    let (inner, group_index) = match tokens.get(index + 1) {
        Some(TokenTree::Punct(bang)) if bang.as_char() == '!' => (true, index + 2),
        _ => (false, index + 1),
    };
    match tokens.get(group_index) {
        Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Bracket => Some((
            Attribute {
                group: group.clone(),
                inner,
            },
            group_index + 1,
        )),
        _ => None,
    }
}

/// The words after `const` or `static` that do not name a value item.
const NOT_VALUE_NAMES: [&str; 5] = ["fn", "mut", "unsafe", "async", "extern"];

/// An item that starts at an index.
enum Item {
    /// `fn <name>`: the index of the name.
    Function(usize),
    /// `const <NAME>` or `static <NAME>`.
    Value(String),
    /// `mod <name>`.
    Module(String),
}

fn item_at(tokens: &[TokenTree], index: usize) -> Option<Item> {
    let (TokenTree::Ident(keyword), Some(TokenTree::Ident(name))) =
        (&tokens[index], tokens.get(index + 1))
    else {
        return None;
    };
    match keyword.to_string().as_str() {
        "fn" => Some(Item::Function(index + 1)),
        "const" | "static" if !NOT_VALUE_NAMES.contains(&name.to_string().as_str()) => {
            Some(Item::Value(name.to_string()))
        }
        "mod" => Some(Item::Module(name.to_string())),
        _ => None,
    }
}

/// Where the walk goes on after an item, and whether the item ended there.
struct Next {
    index: usize,
    ends_item: bool,
}

fn function_item(
    tokens: &[TokenTree],
    start: usize,
    name_index: usize,
    context: &Context,
    file: &mut SourceFile,
    depth: usize,
) -> Next {
    let Some(end) = item_end(tokens, name_index) else {
        return Next {
            index: tokens.len(),
            ends_item: true,
        };
    };
    let mut function = Function::default();
    names_in(&tokens[start..=end], &mut function.names, depth);
    file.functions.push(function);
    let inner_context = Context {
        function: Some(file.functions.len() - 1),
        item: None,
        ..context.clone()
    };
    walk(
        &tokens[name_index + 1..end],
        &inner_context,
        file,
        depth + 1,
    );
    if let TokenTree::Group(body) = &tokens[end] {
        let inner: Vec<TokenTree> = body.stream().into_iter().collect();
        walk(&inner, &inner_context, file, depth + 1);
    }
    Next {
        index: end + 1,
        ends_item: true,
    }
}

fn value_item(
    tokens: &[TokenTree],
    start: usize,
    name: String,
    context: &Context,
    file: &mut SourceFile,
    depth: usize,
) -> Next {
    let end = tokens[start..]
        .iter()
        .position(|tree| matches!(tree, TokenTree::Punct(punct) if punct.as_char() == ';'))
        .map_or(tokens.len(), |offset| start + offset);
    let value = &tokens[start..end];
    let equals = value
        .iter()
        .position(|tree| matches!(tree, TokenTree::Punct(punct) if punct.as_char() == '='));
    if let Some([TokenTree::Literal(literal)]) = equals.map(|position| &value[position + 1..]) {
        if let Some(text) = decoded_string(literal) {
            file.string_items.push((name.clone(), text));
        }
    }
    let inner_context = match context.function {
        Some(_) => context.clone(),
        None => Context {
            item: Some(name),
            ..context.clone()
        },
    };
    walk(&tokens[start + 2..end], &inner_context, file, depth + 1);
    Next {
        index: end + 1,
        ends_item: true,
    }
}

fn module_item(
    tokens: &[TokenTree],
    start: usize,
    name: String,
    path_attribute: Option<String>,
    context: &Context,
    file: &mut SourceFile,
    depth: usize,
) -> Next {
    match tokens.get(start + 2) {
        Some(TokenTree::Group(body)) if body.delimiter() == Delimiter::Brace => {
            let mut inner_context = context.clone();
            inner_context.inline_path.push(name);
            let inner: Vec<TokenTree> = body.stream().into_iter().collect();
            walk(&inner, &inner_context, file, depth + 1);
        }
        _ => file.modules.push(ModuleDeclaration {
            inline_path: context.inline_path.clone(),
            name,
            path_attribute,
            test: context.test,
        }),
    }
    Next {
        index: start + 3,
        ends_item: true,
    }
}

/// Any other tree: a literal is recorded, a group is walked. A brace group
/// or a `;` ends a pending `#[cfg(test)]` item.
fn other_tree(
    tokens: &[TokenTree],
    index: usize,
    context: &Context,
    pending_test: bool,
    file: &mut SourceFile,
    depth: usize,
) -> Next {
    let ends_item = match &tokens[index] {
        TokenTree::Literal(literal) => {
            if let (true, Some(text)) = (context.test, decoded_string(literal)) {
                file.literals.push(StringLiteral {
                    line: literal.span().start().line,
                    text,
                    holder: match (&context.function, &context.item) {
                        (Some(function), _) => Holder::Function(*function),
                        (None, Some(item)) => Holder::Item(item.clone()),
                        (None, None) => Holder::Other,
                    },
                });
            }
            false
        }
        TokenTree::Group(group) => {
            let inner: Vec<TokenTree> = group.stream().into_iter().collect();
            walk(&inner, context, file, depth + 1);
            group.delimiter() == Delimiter::Brace
        }
        TokenTree::Punct(punct) => punct.as_char() == ';',
        TokenTree::Ident(_) => false,
    };
    Next {
        index: index + 1,
        ends_item: ends_item && pending_test,
    }
}

/// The scan of one source text whose code is test code when `test`.
fn read_source(source: &str, test: bool) -> SourceFile {
    let tokens: Vec<TokenTree> = TokenStream::from_str(source)
        .unwrap_or_else(|error| panic!("the source does not lex: {error:?}"))
        .into_iter()
        .collect();
    let mut file = SourceFile::default();
    walk(
        &tokens,
        &Context {
            test,
            ..Context::default()
        },
        &mut file,
        0,
    );
    file
}

// ---------------------------------------------------------------- the rule

/// A seed that breaks the rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Finding {
    file: String,
    line: usize,
    table: String,
    cause: String,
}

/// What the rule saw in the scanned files.
#[derive(Debug, Default, PartialEq, Eq)]
struct Tally {
    scanned_files: usize,
    clock_writes: usize,
    guarded_writes: BTreeMap<&'static str, usize>,
    findings: Vec<Finding>,
}

/// `text` with each `{NAME}` replaced by the one text of the string item
/// `NAME`; a name with no text or with two texts stays.
fn substituted(text: &str, items: &BTreeMap<String, BTreeSet<String>>) -> String {
    let mut text = text.to_owned();
    for name in captures(&text) {
        if let Some([value]) = items
            .get(&name)
            .map(|values| values.iter().collect::<Vec<_>>())
            .as_deref()
        {
            text = text.replace(&format!("{{{name}}}"), value);
        }
    }
    text
}

/// Whether every function that the holder makes responsible names a guard
/// of `family`: the function of the literal, or each function of the file
/// that names the item. An item that no function of its file names fails.
fn guarded(file: &SourceFile, holder: &Holder, family: Family) -> bool {
    let names_guard = |function: &Function| {
        family
            .guards()
            .iter()
            .any(|guard| function.names.contains(*guard))
    };
    match holder {
        Holder::Function(index) => names_guard(&file.functions[*index]),
        Holder::Item(item) => {
            let users: Vec<&Function> = file
                .functions
                .iter()
                .filter(|function| function.names.contains(item))
                .collect();
            !users.is_empty() && users.into_iter().all(names_guard)
        }
        Holder::Other => false,
    }
}

/// Applies the rule to the literals of `file`, named `name`.
fn tally_file(
    name: &str,
    file: &SourceFile,
    items: &BTreeMap<String, BTreeSet<String>>,
    tally: &mut Tally,
) {
    tally.scanned_files += 1;
    for literal in &file.literals {
        for write in sql_writes(&substituted(&literal.text, items), 0) {
            let finding = |table: String, cause: String| Finding {
                file: name.to_owned(),
                line: literal.line,
                table,
                cause,
            };
            match write {
                SqlWrite::Unreadable { table, cause } => {
                    tally.findings.push(finding(table, cause.to_owned()));
                }
                SqlWrite::Keyed {
                    table,
                    spec,
                    values,
                } => {
                    let instants: Vec<String> = values
                        .into_iter()
                        .filter_map(|value| match value {
                            KeyValue::Clock => None,
                            KeyValue::Instant(text) => Some(text),
                        })
                        .collect();
                    match (
                        instants.is_empty(),
                        guarded(file, &literal.holder, spec.family),
                    ) {
                        (true, _) => tally.clock_writes += 1,
                        (false, true) => {
                            *tally.guarded_writes.entry(spec.family.label()).or_default() += 1;
                        }
                        (false, false) => tally.findings.push(finding(
                            table,
                            format!(
                                "{} = {} is not the database clock, and no function that runs \
                                 it calls {}",
                                spec.key,
                                instants.join(" | "),
                                spec.family.guards()[0]
                            ),
                        )),
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------- the files

fn read_text(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

/// Every `.rs` file under `directory`, `depth` levels below the walk's root.
fn rust_files(directory: &Path, depth: usize, files: &mut Vec<PathBuf>) {
    assert!(
        depth <= MAX_DIRECTORY_DEPTH,
        "{} is more than {MAX_DIRECTORY_DEPTH} levels deep",
        directory.display()
    );
    let entries = fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("read the directory {}: {error}", directory.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|error| panic!("read an entry of {}: {error}", directory.display()))
            .path();
        let is_rust = path.extension().is_some_and(|extension| extension == "rs");
        match (path.is_dir(), is_rust) {
            (true, _) => rust_files(&path, depth + 1, files),
            (false, true) => files.push(path),
            (false, false) => {}
        }
    }
}

/// The folder of the submodules of the module whose file is `file`.
fn submodule_directory(file: &Path) -> PathBuf {
    let parent = file.parent().expect("a source file has a folder");
    match file.file_name().and_then(|name| name.to_str()) {
        Some("mod.rs" | "lib.rs" | "main.rs") => parent.to_path_buf(),
        _ => parent.join(file.file_stem().expect("a source file has a stem")),
    }
}

/// The file of the module that `declaration` of `file` declares.
fn module_file(file: &Path, declaration: &ModuleDeclaration) -> PathBuf {
    let folder = declaration
        .inline_path
        .iter()
        .fold(submodule_directory(file), |folder, name| folder.join(name));
    match (
        &declaration.path_attribute,
        declaration.inline_path.is_empty(),
    ) {
        (Some(path), true) => file
            .parent()
            .expect("a source file has a folder")
            .join(path),
        (Some(path), false) => panic!(
            "{}: #[path = {path:?}] inside an inline module is not resolved by this scan",
            file.display()
        ),
        (None, _) => {
            let flat = folder.join(format!("{}.rs", declaration.name));
            match flat.exists() {
                true => flat,
                false => folder.join(&declaration.name).join("mod.rs"),
            }
        }
    }
}

/// Every file of the active module tree reachable from `src/lib.rs`, read,
/// with whether it compiles only under `cfg(test)`.
fn module_tree(root: &Path) -> BTreeMap<PathBuf, SourceFile> {
    let mut files = BTreeMap::new();
    let mut pending = vec![(root.join("src/lib.rs"), false)];
    while let Some((path, test)) = pending.pop() {
        assert!(
            files.len() < MAX_MODULE_FILES,
            "the module tree reaches more than {MAX_MODULE_FILES} files"
        );
        let file = read_source(&read_text(&path), test);
        for declaration in &file.modules {
            pending.push((module_file(&path, declaration), test || declaration.test));
        }
        files.insert(path, file);
    }
    files
}

/// Whether `name` (slash-separated path relative to the crate root) is
/// excluded from scanning.
fn is_excluded(name: &str) -> bool {
    name == GUARD_FILE
        || name == SCAN_FILE
        || OTHER_GUARD_FILES.contains(&name)
        || name.starts_with(SQL_TESTS_DIR)
}

/// The name of `path` in the rule: its path from the folder `root` of its crate.
fn name_in_the_crate(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .expect("a scanned file is in the crate")
        .to_string_lossy()
        .replace('\\', "/")
}

/// The rule over each crate of the core: the active module tree of `src/` reachable
/// from `src/lib.rs`, plus `tests/` when the crate has it. Deferred modules not wired into
/// `src/lib.rs` are skipped until re-enabled.
fn tally_core() -> Tally {
    let mut sources: BTreeMap<PathBuf, (String, SourceFile)> = BTreeMap::new();
    for CoreCrate { root, .. } in core_crates() {
        let mut files = module_tree(&root);
        let tests = root.join("tests");
        let mut test_files = Vec::new();
        if tests.is_dir() {
            rust_files(&tests, 0, &mut test_files);
        }
        for path in test_files {
            let file = read_source(&read_text(&path), true);
            files.insert(path, file);
        }
        sources.extend(files.into_iter().map(|(path, file)| {
            let name = name_in_the_crate(&root, &path);
            (path, (name, file))
        }));
    }
    let mut items: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (name, text) in sources
        .values()
        .flat_map(|(_, file)| file.string_items.iter())
    {
        items.entry(name.clone()).or_default().insert(text.clone());
    }
    let mut tally = Tally::default();
    for (name, file) in sources.values() {
        if !is_excluded(name) {
            tally_file(name, file, &items, &mut tally);
        }
    }
    tally
}

#[test]
fn every_partition_seed_of_test_code_is_the_clock_or_goes_through_a_guard() {
    let tally = tally_core();

    let report: Vec<String> = tally
        .findings
        .iter()
        .map(|finding| {
            format!(
                "{}:{}: {}: {}",
                finding.file, finding.line, finding.table, finding.cause
            )
        })
        .collect();
    assert!(
        report.is_empty(),
        "unguarded partition seeds:\n{}",
        report.join("\n")
    );
    assert!(
        tally.scanned_files > 0,
        "the scan must traverse active crate files: {tally:?}"
    );
}

// ---------------------------------------------------------------- planted seeds

/// The rule over one planted test-code source.
fn tally_planted(source: &str) -> Tally {
    let file = read_source(source, false);
    let mut items: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (name, text) in &file.string_items {
        items.entry(name.clone()).or_default().insert(text.clone());
    }
    let mut tally = Tally::default();
    tally_file("planted.rs", &file, &items, &mut tally);
    tally
}

fn finding_lines(tally: &Tally) -> Vec<usize> {
    tally.findings.iter().map(|finding| finding.line).collect()
}

/// Unguarded seeds of test code, one per line from line 5 to line 16.
const UNGUARDED: &str = r#"
const PARENT: &str = "perennial_workflow_runs";
#[cfg(test)]
mod tests {
    fn a() { query("INSERT INTO perennial_task_runs (id, task_name_id) VALUES (uuidv7(interval '-5 minutes'), $1)"); }
    fn b(id: Uuid) { query("INSERT INTO perennial_task_run_ends (task_run_id, attempt) VALUES ($1, 1)").bind(id); }
    fn c() { query(&format!("UPDATE {PARENT} SET state = 2, id = $2 WHERE id = $1")); }
    fn d() { query("insert into public.perennial_task_runs_c1_l0 (id, task_name_id) select t.task_run_id, 1 from perennial_attempt_queue t"); }
    fn e() { query("UPDATE perennial_workflow_run_steps SET workflow_run_id = CASE WHEN $2 THEN uuidv7() ELSE $3 END"); }
    fn f() { query("CREATE FUNCTION g() RETURNS void LANGUAGE sql AS $$ INSERT INTO perennial_workflow_run_events (workflow_run_id) VALUES (uuidv7(interval '-1 day')) $$"); }
    fn g() { query("INSERT INTO perennial_task_runs SELECT * FROM other"); }
    fn h() { query("UPDATE {UNKNOWN_TABLE} SET id = $1"); }
    fn i() { let _covered = covered_task_range(&pool, at).await; query("UPDATE perennial_workflow_runs SET id = $1"); }
    fn j() { query("INSERT INTO perennial_feed_events (position, event_count) VALUES (42, 1)"); }
    fn k() { query("COPY perennial_feed_events FROM STDIN"); }
    fn l() { query("MERGE INTO perennial_task_run_output USING src ON false WHEN NOT MATCHED THEN DO NOTHING"); }
}
"#;

#[test]
fn each_planted_unguarded_seed_is_found() {
    let tally = tally_planted(UNGUARDED);

    assert_eq!(
        finding_lines(&tally),
        (5..=16).collect::<Vec<_>>(),
        "{tally:?}"
    );
}

/// An item whose SQL a function without a guard runs: found at the line of
/// the item.
const UNGUARDED_ITEM: &str = r#"
#[cfg(test)]
mod tests {
    const RUN_SQL: &str = "INSERT INTO perennial_task_runs (id, retention_class_id) VALUES ($1, $2)";
    async fn guarded(at: DateTime<Utc>) { let covered = covered_task_range(&pool, at).await; run(RUN_SQL, covered.id()); }
    async fn unguarded(id: Uuid) { run(RUN_SQL, id); }
}
"#;

#[test]
fn an_item_that_one_unguarded_function_runs_is_found() {
    let tally = tally_planted(UNGUARDED_ITEM);

    assert_eq!(finding_lines(&tally), vec![4], "{tally:?}");
}

/// Seeds that keep the rule, and seeds outside test code.
const KEPT: &str = r#"
const TASK_RUNS: &str = "perennial_task_runs";
fn product() { query("INSERT INTO perennial_task_runs (id, retention_class_id) VALUES ($1, $2)"); }
#[cfg(test)]
mod tests {
    fn a() { query("INSERT INTO perennial_task_runs (id, retention_class_id) VALUES (uuidv7(), $1), (perennial_now(), $2)"); }
    fn b() { query(&format!("INSERT INTO {TASK_RUNS} (id, retention_class_id) VALUES (CURRENT_TIMESTAMP, $1)")); }
    fn c() { query("INSERT INTO perennial_workflow_runs (id, retention_class_id) SELECT CASE WHEN $2 = 'NOW' THEN uuidv7() ELSE NULL END, 1 FROM perennial_workers"); }
    async fn d(at: DateTime<Utc>) { let covered = covered_workflow_range(&pool, at).await; query("UPDATE perennial_workflow_runs SET id = $2 WHERE id = $1").bind(covered.id()); }
    async fn e(covered: CoveredTaskRange) { query("INSERT INTO perennial_task_run_output (task_run_id, seq) VALUES ($1, 1)").bind(covered.id()); }
    async fn f(covered: CoveredFeedLeaf) { query("INSERT INTO perennial_feed_events (position, event_count) VALUES ($1, 1)").bind(covered.position()); }
    fn g() { query("UPDATE perennial_workflow_runs SET state = 2 WHERE id = $1"); }
    fn h() { query("INSERT INTO perennial_workflow_run_inbox (workflow_run_id, inbox_seq) VALUES ($1, $2)"); }
    fn i() { query("INSERT INTO perennial_feed_pending (seq, event_count) VALUES ($1, $2)"); }
    fn j() { query("SELECT 1 FROM perennial_workers FOR UPDATE; -- INSERT INTO perennial_task_runs (id) VALUES ($1)"); }
    fn k() { query("INSERT INTO perennial_workers (worker_id, detail) VALUES ($1, 'it''s INSERT INTO perennial_task_runs (id) VALUES ($2)')"); }
    fn l() { query("INSERT INTO perennial_task_runs (id) VALUES (perennial_clock_timestamp())"); }
}
fn after_the_test_module() { query("UPDATE perennial_workflow_runs SET id = $1"); }
"#;

#[test]
fn seeds_at_the_clock_guarded_seeds_and_code_outside_tests_pass() {
    let tally = tally_planted(KEPT);

    assert!(tally.findings.is_empty(), "{tally:?}");
    assert_eq!(tally.clock_writes, 4, "{tally:?}");
    assert_eq!(tally.guarded_writes.get("task"), Some(&1), "{tally:?}");
    assert_eq!(tally.guarded_writes.get("workflow"), Some(&1), "{tally:?}");
    assert_eq!(tally.guarded_writes.get("feed"), Some(&1), "{tally:?}");
}

/// Every one of the 15 partitioned tables (and a child leaf of each) is
/// caught when unguarded, accepted when guarded by either guard name of its
/// family, and rejected when guarded only by another family's guard.
#[test]
fn every_partitioned_table_and_guard_pair_enforces_family_isolation() {
    assert_eq!(PARTITIONED_TABLES.len(), 15);
    let all_families = [Family::Task, Family::Workflow, Family::Feed];

    for spec in PARTITIONED_TABLES {
        let leaf = format!("{}_c1_l0", spec.parent);
        for table in [spec.parent, leaf.as_str()] {
            let unguarded = format!(
                "#[cfg(test)]\nfn seed() {{ query(\"INSERT INTO {table} ({}) VALUES ($1)\"); }}\n",
                spec.key
            );
            let tally = tally_planted(&unguarded);
            assert_eq!(
                finding_lines(&tally),
                vec![2],
                "unguarded write to {table} must be caught: {tally:?}"
            );

            for guard in spec.family.guards() {
                let with_guard = format!(
                    "#[cfg(test)]\nfn seed(_g: {guard}) {{ query(\"INSERT INTO {table} ({}) VALUES ($1)\"); }}\n",
                    spec.key
                );
                let tally = tally_planted(&with_guard);
                assert!(
                    tally.findings.is_empty(),
                    "guard {guard} must cover {table}: {tally:?}"
                );
                assert_eq!(
                    tally.guarded_writes.get(spec.family.label()),
                    Some(&1),
                    "{table} with {guard}"
                );
            }

            for other in all_families
                .into_iter()
                .filter(|f| !spec.family.guards().contains(&f.guards()[0]))
            {
                let wrong_guard = other.guards()[0];
                let with_wrong = format!(
                    "#[cfg(test)]\nfn seed() {{ let _ = {wrong_guard}(); query(\"INSERT INTO {table} ({}) VALUES ($1)\"); }}\n",
                    spec.key
                );
                let tally = tally_planted(&with_wrong);
                assert_eq!(
                    finding_lines(&tally),
                    vec![2],
                    "wrong-family guard {wrong_guard} must NOT cover {table}: {tally:?}"
                );
            }
        }
    }
}
