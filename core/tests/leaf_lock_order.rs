//! Source scan: a statement that names two or more leaves of a run takes them in the order
//! in which the drop of an id range takes them (`ALL_FACT_TABLES` in
//! `core/src/core/history/names.rs`).
//!
//! In another order the read and the drop can each hold the leaf that the other waits for
//! (`40P01`). PostgreSQL locks the tables of a `SELECT` in this order: the `WITH` part, the
//! `FROM` part, the select list, the rest; a part in parentheses at its place. The scan
//! follows that order, not the order of the text.
//!
//! What it does not see: the order of two statements of one transaction, and a text that is
//! put together from pieces, when only the whole names two leaves.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// The fact tables in the order of the drop: the task tables, then the workflow tables. The
/// test `the_order_is_the_one_of_the_fact_tables` compares it with the source.
const DROP_ORDER: [&str; 14] = [
    "horsies_task_runs",
    "horsies_task_run_ends",
    "horsies_task_run_superseded_attempts",
    "horsies_task_run_output",
    "horsies_task_run_published_values",
    "horsies_attempt_drain_releases",
    "horsies_workflow_runs",
    "horsies_workflow_run_steps",
    "horsies_workflow_run_step_outcomes",
    "horsies_workflow_run_signals",
    "horsies_workflow_run_signal_replies",
    "horsies_workflow_run_published_values",
    "horsies_workflow_run_wake_ups",
    "horsies_workflow_run_events",
];

/// The placeholder of [`leaves_in_drop_order`]: a statement that starts with it has taken its
/// leaves in the right order already.
const ORDERED_BY_ITS_WITH_PART: &str = "{in_drop_order}";

/// The functions whose statement meets no drop: `(file, function, reason)`.
const NO_DROP_BESIDE_IT: [(&str, &str, &str); 9] = [
    (
        "workflow_engine/durable/inline_step.rs",
        "begin_new_step_sql",
        LIVE,
    ),
    (
        "workflow_engine/durable/inline_step.rs",
        "read_committed_begin_in",
        LIVE,
    ),
    (
        "workflow_engine/durable/inline_step.rs",
        "success_writes_sql",
        LIVE,
    ),
    (
        "workflow_engine/durable/inline_step.rs",
        "failure_writes_sql",
        LIVE,
    ),
    ("workflow_engine/durable/linger.rs", "read_linger_sql", LIVE),
    (
        "workflow_engine/durable/database_step.rs",
        "insert_started_step_in",
        LIVE,
    ),
    (
        "core/history/purge/family_one.rs",
        "eligible_tasks_statement",
        PURGE,
    ),
    ("core/history/purge/tree_sql.rs", "members_statement", PURGE),
    (
        "core/history/purge/tree_sql.rs",
        "eligible_roots_statement",
        PURGE,
    ),
];
const LIVE: &str = "its run is live, and a range with a live run is not dropped";
const PURGE: &str = "a purge batch holds the id range lock, which the drop needs before it starts";

/// The place in [`DROP_ORDER`] of the leaf that the placeholder `name` stands for, in a
/// statement of a workflow run (`of_workflow`) or of a task run. `None`: not a known name.
fn place_of(name: &str, of_workflow: bool) -> Option<usize> {
    let table = match name.strip_suffix("_leaf").unwrap_or(name) {
        "task_runs" => "horsies_task_runs",
        "ends" => "horsies_task_run_ends",
        "superseded" | "sup" => "horsies_task_run_superseded_attempts",
        "output" => "horsies_task_run_output",
        "workflow_runs" => "horsies_workflow_runs",
        "steps" => "horsies_workflow_run_steps",
        "outcomes" => "horsies_workflow_run_step_outcomes",
        "signals" => "horsies_workflow_run_signals",
        "replies" => "horsies_workflow_run_signal_replies",
        "wake_ups" => "horsies_workflow_run_wake_ups",
        "events" => "horsies_workflow_run_events",
        "runs" | "run" if of_workflow => "horsies_workflow_runs",
        "runs" | "run" => "horsies_task_runs",
        "published" | "values" if of_workflow => "horsies_workflow_run_published_values",
        "published" | "values" => "horsies_task_run_published_values",
        _ => return None,
    };
    DROP_ORDER.iter().position(|known| *known == table)
}

/// Where in a `SELECT` a piece of its text stands, in the order in which PostgreSQL takes
/// the tables.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    With,
    From,
    SelectList,
    Rest,
}

/// The placeholders of the leaves in `sql`, in the order in which PostgreSQL locks them.
fn lock_order(sql: &str) -> Vec<String> {
    let mut whole = Vec::new();
    let mut parts: Vec<(Part, Vec<String>)> = Vec::new();
    let mut part = Part::Rest;
    let mut rest = sql;
    let mut earlier_word = String::new();
    while let Some(first) = rest.chars().next() {
        if first == '(' {
            let end = closing(rest);
            parts.push((part, lock_order(&rest[1..end])));
            rest = &rest[(end + 1).min(rest.len())..];
        } else if let Some(after) = rest.strip_prefix("horsies.{") {
            let end = after.find('}').unwrap_or(after.len());
            parts.push((part, vec![after[..end].to_owned()]));
            rest = &after[end..];
        } else if first.is_ascii_alphabetic() || first == '_' {
            let end = rest
                .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .unwrap_or(rest.len());
            let word = rest[..end].to_ascii_lowercase();
            match word.as_str() {
                "with"
                    if !rest[end..]
                        .trim_start()
                        .to_ascii_lowercase()
                        .starts_with("ordinality") =>
                {
                    part = Part::With;
                }
                "select" => part = Part::SelectList,
                "from" if earlier_word != "distinct" => part = Part::From,
                "where" | "group" | "order" | "limit" | "offset" | "having" | "returning" => {
                    part = Part::Rest;
                }
                "union" => {
                    whole.extend(in_order(std::mem::take(&mut parts)));
                    part = Part::Rest;
                }
                _ => {}
            }
            earlier_word = word;
            rest = &rest[end..];
        } else {
            rest = &rest[first.len_utf8()..];
        }
    }
    whole.extend(in_order(parts));
    whole
}

fn in_order(mut parts: Vec<(Part, Vec<String>)>) -> Vec<String> {
    parts.sort_by_key(|(part, _)| *part);
    parts.into_iter().flat_map(|(_, names)| names).collect()
}

/// The index of the parenthesis that closes the one at the start of `text`.
fn closing(text: &str) -> usize {
    let mut depth = 0_usize;
    for (index, c) in text.char_indices() {
        match c {
            '(' => depth += 1,
            ')' if depth == 1 => return index,
            ')' => depth -= 1,
            _ => {}
        }
    }
    text.len()
}

/// What is wrong with the order of the leaves in `sql`; `None` for a statement that keeps
/// the rule.
fn fault_of(sql: &str) -> Option<String> {
    if sql.starts_with(ORDERED_BY_ITS_WITH_PART) {
        return None;
    }
    let names = lock_order(sql);
    if names.iter().collect::<BTreeSet<_>>().len() < 2 {
        return None;
    }
    let of_workflow = names
        .iter()
        .any(|name| place_of(name, false).is_some_and(|place| place >= 6) || name == "run_leaf");
    let mut places = Vec::with_capacity(names.len());
    for name in &names {
        match place_of(name, of_workflow) {
            Some(place) => places.push(place),
            None => {
                return Some(format!(
                    "the placeholder {{{name}}} does not say which fact table its leaf is of; name \
                     it as in `place_of`"
                ))
            }
        }
    }
    let mut held = BTreeSet::new();
    for place in &places {
        let new = held.insert(*place);
        if new && held.last() != Some(place) {
            let tables: Vec<&str> = places.iter().map(|place| DROP_ORDER[*place]).collect();
            return Some(format!(
                "it takes {tables:?}; the drop of a range takes them in the order of \
                 ALL_FACT_TABLES. Start it with leaves_in_drop_order"
            ));
        }
    }
    None
}

/// The string literals of `source` with the line and the function of each.
fn literals(source: &str) -> Vec<(usize, String, String)> {
    let mut found = Vec::new();
    let mut function = String::new();
    let mut lines = 1;
    let mut chars = source.char_indices().peekable();
    while let Some((index, c)) = chars.next() {
        match c {
            '\n' => {
                lines += 1;
                let line = source[index + 1..].lines().next().unwrap_or_default();
                if let Some(after) = line
                    .split("fn ")
                    .nth(1)
                    .filter(|_| !line.trim_start().starts_with("//"))
                {
                    let name = after.split(['(', '<']).next().unwrap_or_default();
                    function = name.to_owned();
                }
            }
            '/' if source[index..].starts_with("//") => {
                while chars.next_if(|(_, c)| *c != '\n').is_some() {}
            }
            '\'' if source[index..].starts_with("'\"'") => {
                let _quote = chars.next();
                let _end = chars.next();
            }
            '"' => {
                let line = lines;
                let mut text = String::new();
                while let Some((_, c)) = chars.next() {
                    match c {
                        '"' => break,
                        '\\' => {
                            if let Some((_, escaped)) = chars.next() {
                                lines += usize::from(escaped == '\n');
                                text.push(if escaped == '"' { '"' } else { ' ' });
                            }
                        }
                        c => {
                            lines += usize::from(c == '\n');
                            text.push(c);
                        }
                    }
                }
                found.push((line, function.clone(), text));
            }
            _ => {}
        }
    }
    found
}

/// The Rust files of the library that are no tests.
fn library_sources(folder: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(folder).expect("read a source folder") {
        let path = entry.expect("an entry of a source folder").path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        if name.contains("tests") || name.contains("test_") || name == "ddl.rs" {
            continue;
        }
        if path.is_dir() {
            library_sources(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            found.push(path);
        }
    }
}

#[test]
fn every_statement_takes_the_leaves_of_a_run_in_the_order_of_their_drop() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    library_sources(&root, &mut files);
    let mut faults = Vec::new();
    let mut exempt_seen = BTreeSet::new();
    let mut checked = 0;
    for file in files {
        let source = fs::read_to_string(&file).expect("read a source file");
        let library = source
            .split("\n#[cfg(test)]\nmod tests {")
            .next()
            .unwrap_or_default();
        let name = file
            .strip_prefix(&root)
            .expect("a file of the library")
            .to_string_lossy()
            .into_owned();
        for (line, function, text) in literals(library) {
            if lock_order(&text).len() < 2 {
                continue;
            }
            checked += 1;
            let Some(fault) = fault_of(&text) else {
                continue;
            };
            let exempt = NO_DROP_BESIDE_IT
                .iter()
                .position(|(of, by, _reason)| *of == name && *by == function);
            match exempt {
                Some(index) => {
                    let _new = exempt_seen.insert(index);
                }
                None => faults.push(format!(
                    "{name}:{line}, the statement of `{function}`: {fault}"
                )),
            }
        }
    }
    assert!(
        checked > 15,
        "the scan found only {checked} statements with two leaves"
    );
    assert!(faults.is_empty(), "{}", faults.join("\n"));
    let unused: Vec<_> = (0..NO_DROP_BESIDE_IT.len())
        .filter(|index| !exempt_seen.contains(index))
        .map(|index| NO_DROP_BESIDE_IT[index])
        .collect();
    assert!(
        unused.is_empty(),
        "these need no exemption any more: {unused:?}"
    );
}

#[test]
fn the_order_is_the_one_of_the_fact_tables() {
    let names = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/core/history/names.rs");
    let source = fs::read_to_string(names).expect("read names.rs");
    let tables = source
        .split("pub const TASK_FACT_TABLES")
        .nth(1)
        .expect("the task fact tables");
    let found: Vec<&str> = tables
        .split("table_name: \"")
        .skip(1)
        .filter_map(|after| after.split('"').next())
        .take(DROP_ORDER.len())
        .collect();
    assert_eq!(found, DROP_ORDER);
}

/// The scan reads the order of the locks: `FROM` before the select list, and it follows a
/// part in parentheses.
#[test]
fn the_scan_refuses_the_statements_that_gave_a_deadlock() {
    for wrong in [
        "SELECT 1 FROM (SELECT 1) AS one LEFT JOIN horsies.{ends_leaf} e ON true \
         LEFT JOIN horsies.{runs_leaf} t ON true",
        "SELECT (SELECT 1 FROM horsies.{runs}) FROM horsies.{steps} s",
        "SELECT EXISTS (SELECT 1 FROM horsies.{sup_leaf}) OR EXISTS (SELECT 1 FROM horsies.{ends_leaf})",
        "SELECT 1 FROM horsies.{runs} r LEFT JOIN horsies.{published} p ON true \
         LEFT JOIN horsies.{steps} s ON true",
    ] {
        assert!(fault_of(wrong).is_some(), "{wrong}");
    }
    for right in [
        "SELECT 1 FROM horsies.{runs_leaf} t LEFT JOIN horsies.{ends_leaf} e ON true",
        "SELECT (SELECT 1 FROM horsies.{outcomes}) FROM horsies.{runs} r JOIN horsies.{steps} s ON true",
        "{in_drop_order}SELECT 1 FROM horsies.{steps} s JOIN horsies.{runs} r ON true",
    ] {
        assert_eq!(fault_of(right), None, "{right}");
    }
}
