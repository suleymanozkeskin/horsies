//! Source scan: each statement that writes a column of the digest of the registry.
//!
//! A send writes the ids that its process read, and only while `perennial_cluster_settings` holds
//! the digest that the process read with them. So each transaction that changes a row or a column
//! of `perennial_registry_digest()` must store the digest again, as its last write of the
//! registry. The tables and the columns of this scan come from the text of that function.
//!
//! What it does not see: a statement that names its table only at run time. The reader of the SQL
//! texts refuses such a text when it has no sample for it.

use std::collections::{BTreeMap, BTreeSet};

use perennial_core::BASELINE_SQL_FILE_TEXTS;

use crate::sql_of_source::sql_of_the_source;

/// The function of the schema that makes the digest.
const DIGEST: &str = "perennial_registry_digest";

/// Each statement that writes a column of the digest: its file, and what it writes. All of them
/// run in a registration or in a refresh of its task rows, and both store the digest after them
/// ([`STORED_BY`]).
const WRITERS: [(&str, &str); 7] = [
    ("broker/registries.rs", "INSERT INTO perennial_queues"),
    (
        "broker/registries.rs",
        "UPDATE perennial_queues SET priority",
    ),
    // The attempt routes, and the routes of wake-ups, which the digest leaves out.
    (
        "broker/registries/batched_rows.rs",
        "INSERT INTO perennial_claim_routes",
    ),
    (
        "broker/registries/batched_rows.rs",
        "INSERT INTO perennial_claim_routes",
    ),
    (
        "broker/registries/batched_rows.rs",
        "INSERT INTO perennial_task_names",
    ),
    (
        "broker/registries/batched_rows.rs",
        "INSERT INTO perennial_task_options",
    ),
    (
        "broker/registries/batched_rows.rs",
        "UPDATE perennial_task_names SET execution_mode, kind, options_id, queue_id, retention_class_id",
    ),
];

/// The statements that store the digest: the settings of a whole declaration, and the end of a
/// write of task rows alone.
const STORED_BY: [&str; 2] = ["broker/registries.rs", "broker/registries/batched_rows.rs"];

/// The words and the signs `( ) , = . ;` of `sql` in lower case, with no comment and no schema
/// name `perennial`. Pure.
fn tokens(sql: &str) -> Vec<String> {
    let mut all: Vec<String> = Vec::new();
    for line in sql.lines() {
        let code = line.split("--").next().unwrap_or(line).to_lowercase();
        let mut word = String::new();
        for sign in code.chars().chain([' ']) {
            if sign.is_alphanumeric() || sign == '_' {
                word.push(sign);
                continue;
            }
            if !word.is_empty() {
                all.push(std::mem::take(&mut word));
            }
            if "(),=.;".contains(sign) {
                all.push(sign.to_string());
            }
        }
    }
    let mut kept: Vec<String> = Vec::with_capacity(all.len());
    for token in all {
        if token == "." && kept.last().is_some_and(|last| last == "perennial") {
            let _schema = kept.pop();
            continue;
        }
        kept.push(token);
    }
    kept
}

/// The columns that the digest reads of each table, from the text of its function. Pure.
fn columns_of_the_digest() -> BTreeMap<String, BTreeSet<String>> {
    let body = BASELINE_SQL_FILE_TEXTS
        .iter()
        .find_map(|(_name, text)| text.split_once(&format!("CREATE FUNCTION {DIGEST}()")))
        .and_then(|(_before, after)| after.split("$perennial$").nth(1))
        .expect("the baseline has the function of the digest");
    let words = tokens(body);
    let aliases: BTreeMap<&str, &str> = words
        .windows(3)
        .filter(|three| matches!(three[0].as_str(), "from" | "join"))
        .filter(|three| three[1].starts_with("perennial_"))
        .map(|three| (three[2].as_str(), three[1].as_str()))
        .collect();
    let mut columns: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for three in words.windows(3).filter(|three| three[1] == ".") {
        let table = aliases
            .get(three[0].as_str())
            .unwrap_or_else(|| panic!("{}.{} names no table", three[0], three[2]));
        let _new = columns
            .entry((*table).to_owned())
            .or_default()
            .insert(three[2].clone());
    }
    columns
}

/// The columns that the list after the word `SET` at `words[at]` gives a value. Pure.
fn assigned(words: &[String], at: usize) -> BTreeSet<String> {
    let mut depth = 0_usize;
    let mut starts_an_assignment = true;
    let mut found = BTreeSet::new();
    for (place, word) in words.iter().enumerate().skip(at + 1) {
        match (word.as_str(), depth) {
            ("from" | "where" | "returning" | ";", 0) => break,
            // `(a, b) = (..)`: each name of the first list gets a value.
            ("(", 0) if starts_an_assignment => {
                let names = words[place + 1..].iter().take_while(|name| *name != ")");
                found.extend(names.filter(|name| *name != ",").cloned());
                depth = 1;
            }
            ("(", _) => depth += 1,
            (")", 0) => break,
            (")", _) => depth -= 1,
            (",", 0) => {
                starts_an_assignment = true;
                continue;
            }
            (_, 0) if starts_an_assignment => {
                let _new = found.insert(word.clone());
            }
            _ => {}
        }
        starts_an_assignment = false;
    }
    found
}

/// What the statements of `sql` write of `columns`. Pure.
fn writes_of(sql: &str, columns: &BTreeMap<String, BTreeSet<String>>) -> Vec<String> {
    let words = tokens(sql);
    let is = |at: usize, wanted: &str| words.get(at).is_some_and(|word| word == wanted);
    let mut found = Vec::new();
    for (at, table) in words.iter().enumerate() {
        let Some(of_the_digest) = columns.get(table) else {
            continue;
        };
        let after = |before: &[&str]| {
            at.checked_sub(before.len())
                .is_some_and(|start| words[start..at].iter().eq(before.iter()))
        };
        for write in [
            &["insert", "into"][..],
            &["merge", "into"],
            &["delete", "from"],
            &["delete", "from", "only"],
            &["truncate"],
            &["truncate", "table"],
        ] {
            if after(write) {
                found.push(format!("{} {table}", write.join(" ").to_uppercase()));
            }
        }
        if after(&["update"]) || after(&["update", "only"]) {
            let set = (at + 1..at + 4)
                .find(|place| is(*place, "set"))
                .unwrap_or_else(|| panic!("an update of {table} with no list: {sql}"));
            let written: Vec<String> = assigned(&words, set)
                .intersection(of_the_digest)
                .cloned()
                .collect();
            if !written.is_empty() {
                found.push(["UPDATE", table, "SET", &written.join(", ")].join(" "));
            }
        }
    }
    found
}

/// The writes of the source and of the schema, each with its file.
fn writes_of_the_product() -> Vec<(String, String)> {
    let columns = columns_of_the_digest();
    let source = sql_of_the_source().into_iter().map(|text| {
        let (file, _line) = text.place.rsplit_once(':').unwrap_or((&text.place, ""));
        (file.to_owned(), text.sql)
    });
    let schema = BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()));
    let mut found: Vec<(String, String)> = source
        .chain(schema)
        .flat_map(|(file, sql)| {
            writes_of(&sql, &columns)
                .into_iter()
                .map(move |write| (file.clone(), write))
        })
        .collect();
    found.sort();
    found
}

/// A new writer of a column of the digest fails here. It must run under the registry order lock,
/// before the digest is stored in the same transaction. Else a send writes ids that do not mean
/// its task any more.
#[test]
fn only_a_registration_writes_a_column_of_the_digest_of_the_registry() {
    let expected: Vec<(String, String)> = WRITERS
        .iter()
        .map(|(file, write)| ((*file).to_owned(), (*write).to_owned()))
        .collect();
    assert_eq!(writes_of_the_product(), expected);
}

#[test]
fn the_digest_is_stored_by_a_whole_declaration_and_by_a_write_of_task_rows() {
    let mut stored: Vec<String> = sql_of_the_source()
        .into_iter()
        .filter(|text| text.sql.contains(DIGEST))
        .map(|text| {
            let (file, _line) = text.place.rsplit_once(':').unwrap_or((&text.place, ""));
            file.to_owned()
        })
        .collect();
    stored.sort();
    assert_eq!(stored, STORED_BY);
}

/// The columns that a send takes from the registry. A column that it takes and the digest leaves
/// out would change with no new digest.
#[test]
fn the_digest_reads_each_column_that_a_send_takes_from_the_registry() {
    let columns = columns_of_the_digest();
    let of = |table: &str| {
        columns[table]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        of("perennial_task_names"),
        [
            "execution_mode",
            "kind",
            "name",
            "options_id",
            "queue_id",
            "retention_class_id",
            "run_limit_id",
            "task_name_id",
        ]
    );
    assert_eq!(
        of("perennial_task_options"),
        ["options_digest", "options_id"]
    );
    assert_eq!(of("perennial_queues"), ["name", "priority", "queue_id"]);
    assert_eq!(
        of("perennial_claim_routes"),
        ["execution_mode", "kind", "queue_id", "route_id"]
    );
    assert_eq!(columns.len(), 4, "{columns:?}");
}

/// The scan sees each form of a write, and it leaves the columns out that no send reads.
#[test]
fn the_scan_finds_a_write_in_each_of_its_forms() {
    let columns = columns_of_the_digest();
    let writes = |sql: &str| writes_of(sql, &columns);
    assert_eq!(
        writes("update perennial.perennial_queues as q set priority = q.priority + 1 where true"),
        ["UPDATE perennial_queues SET priority"]
    );
    assert_eq!(
        writes(
            "UPDATE perennial_task_names SET (kind, placement) = (SELECT 1, 2), name = lower(name)"
        ),
        ["UPDATE perennial_task_names SET kind, name"]
    );
    assert_eq!(
        writes("UPDATE perennial_task_names t SET placement = 1, tests_owed = greatest(0, t.kind) WHERE t.kind = 1"),
        Vec::<String>::new()
    );
    assert_eq!(
        writes("WITH gone AS (DELETE FROM perennial.perennial_queues RETURNING 1) SELECT 1"),
        ["DELETE FROM perennial_queues"]
    );
    assert_eq!(
        writes("INSERT INTO perennial_claim_routes SELECT 1; -- INSERT INTO perennial_queues"),
        ["INSERT INTO perennial_claim_routes"]
    );
    assert_eq!(
        writes("SELECT 1 FROM perennial.perennial_queues FOR UPDATE"),
        Vec::<String>::new()
    );
}
