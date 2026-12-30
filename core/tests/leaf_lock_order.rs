//! Source scan: a statement that names two or more leaves of a run takes them in the order
//! in which the drop of an id range takes them (`ALL_FACT_TABLES` in
//! `core/store/src/history/names.rs`).
//!
//! In another order the read and the drop can each hold the leaf that the other waits for
//! (`40P01`). PostgreSQL locks the tables of a statement in this order when it reads the
//! text: the `WITH` part, the table that the statement writes, the `FROM` part, the select
//! list, the rest; a part in parentheses at its place. A prepared statement is read once, and
//! its later runs lock the `WITH` part last. The scan does not know how a statement is sent,
//! so a statement keeps the rule in both orders.
//!
//! What it does not see: the order of two statements of one transaction, and a text that is
//! put together from pieces, when only the whole names two leaves.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::core_crates::{core_crates, place_in_the_core};

/// The fact tables in the order of the drop: the task tables, then the workflow tables. The
/// test `the_order_is_the_one_of_the_fact_tables` compares it with the source.
const DROP_ORDER: [&str; 14] = [
    "perennial_task_runs",
    "perennial_task_run_ends",
    "perennial_task_run_superseded_attempts",
    "perennial_task_run_output",
    "perennial_task_run_published_values",
    "perennial_attempt_drain_releases",
    "perennial_workflow_runs",
    "perennial_workflow_run_steps",
    "perennial_workflow_run_step_outcomes",
    "perennial_workflow_run_signals",
    "perennial_workflow_run_signal_replies",
    "perennial_workflow_run_published_values",
    "perennial_workflow_run_wake_ups",
    "perennial_workflow_run_events",
];

/// The placeholder of [`leaves_in_drop_order`]: a statement that starts with it has taken its
/// leaves in the right order already.
const ORDERED_BY_ITS_WITH_PART: &str = "{in_drop_order}";

/// The parts that several statements share: `(placeholder, function)`. The function gives the
/// text of the placeholder. A part can hold another one that stands after it here.
const SHARED_PARTS: [(&str, &str); 2] = [
    ("{publishing_step}", "publishing_step_joins"),
    ("{step_value}", "step_value_joins"),
];

/// The functions whose statement meets no drop: `(file, function, reason)`.
const NO_DROP_BESIDE_IT: [(&str, &str, &str); 13] = [
    ("durable/graph_steps.rs", "load_step_values_in", LIVE),
    (
        "durable/inline_step.rs",
        "set_live_facts_of_open_step_in",
        LIVE,
    ),
    ("durable/inline_step.rs", "release_attempt_in", LIVE),
    ("durable/inline_step.rs", "begin_new_step_sql", LIVE),
    ("durable/inline_step.rs", "read_committed_begin_in", LIVE),
    ("durable/inline_step.rs", "folded_end_success_sql", LIVE),
    ("durable/inline_step.rs", "success_writes_sql", LIVE),
    ("durable/inline_step.rs", "failure_writes_sql", LIVE),
    ("durable/linger.rs", "read_linger_sql", LIVE),
    ("durable/database_step.rs", "insert_started_step_in", LIVE),
    (
        "history/purge/family_one.rs",
        "eligible_tasks_statement",
        PURGE,
    ),
    ("history/purge/tree_sql.rs", "members_statement", PURGE),
    (
        "history/purge/tree_sql.rs",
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
        "task_runs" => "perennial_task_runs",
        "ends" => "perennial_task_run_ends",
        "superseded" | "sup" => "perennial_task_run_superseded_attempts",
        "output" => "perennial_task_run_output",
        "workflow_runs" => "perennial_workflow_runs",
        "steps" => "perennial_workflow_run_steps",
        "outcomes" => "perennial_workflow_run_step_outcomes",
        "signals" => "perennial_workflow_run_signals",
        "replies" => "perennial_workflow_run_signal_replies",
        "wake_ups" => "perennial_workflow_run_wake_ups",
        "events" => "perennial_workflow_run_events",
        "runs" | "run" if of_workflow => "perennial_workflow_runs",
        "runs" | "run" => "perennial_task_runs",
        "published" | "values" if of_workflow => "perennial_workflow_run_published_values",
        "published" | "values" => "perennial_task_run_published_values",
        _ => return None,
    };
    DROP_ORDER.iter().position(|known| *known == table)
}

/// Where in a `SELECT` a piece of its text stands, in the order in which PostgreSQL takes
/// the tables.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    With,
    /// The table that an `INSERT`, an `UPDATE` or a `DELETE` writes.
    Written,
    From,
    SelectList,
    Rest,
}

/// When PostgreSQL locks the tables of a `WITH` part.
#[derive(Clone, Copy)]
enum WithPart {
    /// Before the main part: the server reads the text of the statement.
    First,
    /// After it: a later run of a prepared statement.
    Last,
}

/// The placeholders of the leaves in `sql`, in the order in which PostgreSQL locks them.
fn lock_order(sql: &str, with_part: WithPart) -> Vec<String> {
    let mut whole = Vec::new();
    let mut parts: Vec<(Part, Vec<String>)> = Vec::new();
    let mut part = Part::Rest;
    let mut rest = sql;
    let mut earlier_word = String::new();
    let mut deletes = false;
    while let Some(first) = rest.chars().next() {
        if first == '(' {
            let end = closing(rest);
            parts.push((part, lock_order(&rest[1..end], with_part)));
            rest = &rest[(end + 1).min(rest.len())..];
        } else if let Some(after) = rest.strip_prefix("perennial.{") {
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
                "select" | "set" => part = Part::SelectList,
                "into" => part = Part::Written,
                "update"
                    if earlier_word != "for" && earlier_word != "key" && earlier_word != "do" =>
                {
                    part = Part::Written;
                }
                "delete" => deletes = true,
                "from" if deletes => {
                    deletes = false;
                    part = Part::Written;
                }
                "using" => part = Part::From,
                "from" if earlier_word != "distinct" => part = Part::From,
                "where" | "group" | "order" | "limit" | "offset" | "having" | "returning" => {
                    part = Part::Rest;
                }
                "union" => {
                    whole.extend(in_order(std::mem::take(&mut parts), with_part));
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
    whole.extend(in_order(parts, with_part));
    whole
}

fn in_order(mut parts: Vec<(Part, Vec<String>)>, with_part: WithPart) -> Vec<String> {
    parts.sort_by_key(|(part, _)| match with_part {
        WithPart::First => (false, *part),
        WithPart::Last => (*part == Part::With, *part),
    });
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
///
/// `after` is the source after the text: a statement that starts with the unused `WITH` part
/// names in the call of `leaves_in_drop_order` each leaf that its text names.
fn fault_of(sql: &str, after: &str) -> Option<String> {
    if sql.starts_with(ORDERED_BY_ITS_WITH_PART) {
        return leaves_that_the_call_forgets(sql, after);
    }
    [WithPart::First, WithPart::Last]
        .into_iter()
        .find_map(|with_part| fault_in(&lock_order(sql, with_part)))
}

/// The leaves of `sql` that the first call of `leaves_in_drop_order` in `after` does not name.
fn leaves_that_the_call_forgets(sql: &str, after: &str) -> Option<String> {
    let call = after
        .split("leaves_in_drop_order(&[")
        .nth(1)
        .and_then(|call| call.split(']').next())
        .unwrap_or_default();
    let named: BTreeSet<&str> = call.split('"').skip(1).step_by(2).collect();
    let of_workflow = named
        .iter()
        .any(|table| table.starts_with("perennial_workflow_run"));
    let forgotten: Vec<String> = lock_order(sql, WithPart::First)
        .into_iter()
        .filter(|name| {
            !place_of(name, of_workflow).is_some_and(|place| named.contains(DROP_ORDER[place]))
        })
        .collect();
    (!forgotten.is_empty()).then(|| {
        format!(
            "its call of leaves_in_drop_order names {named:?}, and not the leaves {forgotten:?}"
        )
    })
}

/// What is wrong with `names`, the leaves of one statement in the order of their locks.
fn fault_in(names: &[String]) -> Option<String> {
    if names.iter().collect::<BTreeSet<_>>().len() < 2 {
        return None;
    }
    let of_workflow = names
        .iter()
        .any(|name| place_of(name, false).is_some_and(|place| place >= 6) || name == "run_leaf");
    let mut places = Vec::with_capacity(names.len());
    for name in names {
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

/// A string literal of a source file.
struct Literal {
    line: usize,
    function: String,
    text: String,
    /// The place in the source after it.
    end: usize,
}

/// The length of the raw string at the start of `text`; `None` when there is none. No
/// statement of the library stands in a raw string, so the scan steps over it.
fn raw_string_length(text: &str) -> Option<usize> {
    let after = text.strip_prefix('r')?;
    let hashes = after.len() - after.trim_start_matches('#').len();
    let body = after[hashes..].strip_prefix('"')?;
    let close = format!("\"{}", "#".repeat(hashes));
    let end = body.find(&close)?;
    Some(1 + hashes + 1 + end + close.len())
}

/// The string literals of `source`.
fn literals(source: &str) -> Vec<Literal> {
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
            'r' if raw_string_length(&source[index..]).is_some() => {
                let end = index + raw_string_length(&source[index..]).unwrap_or_default();
                while let Some((_, c)) = chars.next_if(|(at, _)| *at < end) {
                    lines += usize::from(c == '\n');
                }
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
                found.push(Literal {
                    line,
                    function: function.clone(),
                    text,
                    end: chars.peek().map_or(source.len(), |(index, _)| *index),
                });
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

/// The library part of each source file of the core, with the name of the file.
fn library_texts() -> Vec<(String, String)> {
    let mut texts = Vec::new();
    for one in core_crates() {
        let root = one.source();
        let mut files = Vec::new();
        library_sources(&root, &mut files);
        for file in files {
            let source = fs::read_to_string(&file).expect("read a source file");
            let library = source
                .split("\n#[cfg(test)]\nmod tests {")
                .next()
                .unwrap_or_default();
            let name = file.strip_prefix(&root).expect("a file of the library");
            texts.push((name.to_string_lossy().into_owned(), library.to_owned()));
        }
    }
    texts
}

/// The text of each part of [`SHARED_PARTS`] in `texts`, in the same order.
fn shared_part_texts(texts: &[(String, String)]) -> [String; SHARED_PARTS.len()] {
    SHARED_PARTS.map(|(placeholder, by)| {
        let mut of_the_part: Vec<String> = texts
            .iter()
            .filter(|(_, library)| library.contains(&format!("fn {by}(")))
            .flat_map(|(_, library)| literals(library))
            .filter(|literal| literal.function == by && literal.text.contains("perennial.{"))
            .map(|literal| literal.text)
            .collect();
        assert_eq!(of_the_part.len(), 1, "the texts of {placeholder} in `{by}`");
        of_the_part.remove(0)
    })
}

/// `sql` with the text of each shared part in its place: what the server gets.
fn with_shared_parts(sql: &str, parts: &[String]) -> String {
    SHARED_PARTS
        .iter()
        .zip(parts)
        .fold(sql.to_owned(), |sql, ((placeholder, _), text)| {
            sql.replace(placeholder, text)
        })
}

#[test]
fn every_statement_takes_the_leaves_of_a_run_in_the_order_of_their_drop() {
    let texts = library_texts();
    let parts = shared_part_texts(&texts);
    let mut faults = Vec::new();
    let mut exempt_seen = BTreeSet::new();
    let mut checked = 0;
    for (name, library) in &texts {
        for Literal {
            line,
            function,
            text,
            end,
        } in literals(library)
        {
            // A part is no statement: it is checked inside each statement that holds it.
            if SHARED_PARTS.iter().any(|(_, by)| *by == function) {
                continue;
            }
            let text = with_shared_parts(&text, &parts);
            if lock_order(&text, WithPart::First).len() < 2 {
                continue;
            }
            checked += 1;
            let Some(fault) = fault_of(&text, &library[end..]) else {
                continue;
            };
            let exempt = NO_DROP_BESIDE_IT
                .iter()
                .position(|(of, by, _reason)| of == name && *by == function);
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
    let names = place_in_the_core("history/names.rs");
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

/// A quote in a raw string, in a character or in a comment does not shift the scan.
#[test]
fn the_scan_finds_a_statement_after_quotes_that_open_no_string() {
    let source = "fn before() { let a = r#\"{\"a\": 1}\"#; let b = '\"'; } // a \" here\n\
                  fn read_sql() { \"SELECT 1\" }";
    let found: Vec<(String, String)> = literals(source)
        .into_iter()
        .map(|literal| (literal.function, literal.text))
        .collect();
    assert_eq!(found, [("read_sql".to_owned(), "SELECT 1".to_owned())]);
}

/// The scan reads the order of the locks: `FROM` before the select list, and it follows a
/// part in parentheses.
#[test]
fn the_scan_refuses_the_statements_that_gave_a_deadlock() {
    for wrong in [
        "SELECT 1 FROM (SELECT 1) AS one LEFT JOIN perennial.{ends_leaf} e ON true \
         LEFT JOIN perennial.{runs_leaf} t ON true",
        "SELECT (SELECT 1 FROM perennial.{runs}) FROM perennial.{steps} s",
        "SELECT EXISTS (SELECT 1 FROM perennial.{sup_leaf}) OR EXISTS (SELECT 1 FROM perennial.{ends_leaf})",
        "SELECT 1 FROM perennial.{runs} r LEFT JOIN perennial.{published} p ON true \
         LEFT JOIN perennial.{steps} s ON true",
        "WITH old AS (SELECT 1 FROM perennial.{runs}) SELECT 1 FROM perennial.{steps} s, old",
        "INSERT INTO perennial.{steps} SELECT 1 FROM perennial.{runs}",
        "UPDATE perennial.{steps} s SET state = 1 FROM perennial.{runs} r WHERE true",
        "DELETE FROM perennial.{outcomes} o USING perennial.{steps} s WHERE true",
        "{in_drop_order}SELECT 1 FROM perennial.{steps} s JOIN perennial.{runs} r ON true",
    ] {
        assert!(fault_of(wrong, "").is_some(), "{wrong}");
    }
    let call = "leaves_in_drop_order(&[(\"perennial_workflow_runs\", &r), (\"perennial_workflow_run_steps\", &s)])";
    for right in [
        "SELECT 1 FROM perennial.{runs_leaf} t LEFT JOIN perennial.{ends_leaf} e ON true",
        "SELECT (SELECT 1 FROM perennial.{outcomes}) FROM perennial.{runs} r JOIN perennial.{steps} s ON true",
        "{in_drop_order}SELECT 1 FROM perennial.{steps} s JOIN perennial.{runs} r ON true",
    ] {
        assert_eq!(fault_of(right, call), None, "{right}");
    }
}

/// A shared part brings its leaves into the statement that holds it: such a statement needs
/// the unused `WITH` part, and the call must name the leaves of the part too.
#[test]
fn the_leaves_of_a_shared_part_count_in_the_statement_that_holds_it() {
    let parts = shared_part_texts(&library_texts());
    let whole = |sql: &str| with_shared_parts(sql, &parts);

    let unordered = whole("SELECT 1 FROM perennial.{steps} s {step_value}");
    assert!(fault_of(&unordered, "").is_some(), "{unordered}");

    let ordered = whole("{in_drop_order}SELECT 1 FROM perennial.{steps} s {step_value}");
    let steps_only = "leaves_in_drop_order(&[(\"perennial_workflow_run_steps\", &s)])";
    assert!(fault_of(&ordered, steps_only).is_some(), "{ordered}");
    let both = "leaves_in_drop_order(&[(\"perennial_task_run_ends\", &e), \
                (\"perennial_workflow_run_steps\", &s)])";
    assert_eq!(fault_of(&ordered, both), None, "{ordered}");
}
