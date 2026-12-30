//! Structural guard over every statement that sets the `state` of a workflow run.
//!
//! A change of the state of a run must, in the same transaction:
//!
//! 1. raise `state_change_seq` (`state_change_seq = state_change_seq + 1` in the
//!    same statement), and
//! 2. owe the notice `run_change` (`perennial_owe_run_change(run_id)`, or a Rust
//!    call that runs it) in the same function.
//!
//! The scan covers the baseline functions in `core/store/baseline/*.sql` (one unit per
//! function; one statement per `;`) and the production functions of
//! `core/src/` (one unit per `fn`, the statement texts and the called names of
//! its body). A new writer that forgets either part fails here.
//!
//! One writer builds its statement from parts (`lifecycle/transitions.rs`: the
//! `SET` list is made in one function and the statement in another). The scan
//! names its file as a unit and requires the same two facts of the whole file.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{TokenStream, TokenTree};

use crate::core_crates::production_sources_of_the_core;
use crate::production_sources::{attribute_at, item_end, ProductionSource};

/// The source file of the one writer that composes its statement from parts.
const COMPOSED_WRITER_FILE: &str = "workflow_engine/lifecycle/transitions.rs";

/// Names that run `perennial_owe_run_change` for a Rust caller.
const OWE_RUN_CHANGE_NAMES: [&str; 4] = [
    "OWE_RUN_CHANGE",
    "OWE_DURABLE_RUN_CHANGE",
    "owe_run_change_in",
    "notice_state_change_in",
];

/// The compact text of a statement that raises the counter.
const RAISE: &str = "STATE_CHANGE_SEQ=STATE_CHANGE_SEQ+1";

/// One function (or one file part outside any function) of production code.
struct Unit {
    place: String,
    literals: Vec<String>,
    names: BTreeSet<String>,
}

impl Unit {
    fn new(place: String) -> Self {
        Self {
            place,
            literals: Vec::new(),
            names: BTreeSet::new(),
        }
    }
}

/// Removes SQL line comments, whitespace and case, and the schema qualifier.
fn compact_sql(sql: &str) -> String {
    let mut text = String::with_capacity(sql.len());
    for line in sql.lines() {
        text.push_str(line.find("--").map_or(line, |at| &line[..at]));
        text.push('\n');
    }
    text.chars()
        .filter(|ch| !ch.is_whitespace())
        .collect::<String>()
        .to_ascii_uppercase()
        .replace("PERENNIAL.PERENNIAL_", "PERENNIAL_")
}

/// Whether the compact statement sets the state of a workflow run.
///
/// Rust statements name the run leaf as `{...}` (keyed by `id` and
/// `retention_class_id`); the step leaves are keyed by `workflow_run_id`.
/// Baseline statements name the run leaf `%I` or the table itself.
fn sets_run_state(compact: &str) -> bool {
    let table_update = compact.contains("UPDATEPERENNIAL_WORKFLOW_RUNSSETSTATE=")
        || compact.contains("UPDATE%ISETSTATE=");
    let leaf_update = compact.contains("SETSTATE=")
        && compact.contains("UPDATEPERENNIAL.{")
        && compact.contains("WHEREID=$1ANDRETENTION_CLASS_ID=$2");
    table_update || leaf_update
}

/// The text of each `CREATE FUNCTION` of a baseline file with its name.
fn sql_functions(sql: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut rest = sql;
    while let Some(at) = rest.find("CREATE FUNCTION ") {
        let after = &rest[at + "CREATE FUNCTION ".len()..];
        let name_end = after
            .find('(')
            .expect("a function name ends at its arguments");
        let name = after[..name_end].trim().to_owned();
        let end = after.find("CREATE FUNCTION ").unwrap_or(after.len());
        found.push((name, after[..end].to_owned()));
        rest = &after[end..];
    }
    found
}

/// Adds the literals and names of `stream` to `unit`, and opens one unit for each `fn`.
fn collect(stream: TokenStream, file: &str, unit: &mut Unit, units: &mut Vec<Unit>) {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    let mut at = 0;
    while at < tokens.len() {
        if attribute_at(&tokens, at).is_some() {
            at += 2;
            continue;
        }
        match (&tokens[at], tokens.get(at + 1)) {
            (TokenTree::Ident(word), Some(TokenTree::Ident(name))) if word == "fn" => {
                let end = item_end(&tokens, at);
                let mut own = Unit::new(format!("{file}::{name}"));
                for token in &tokens[at..end] {
                    if let TokenTree::Group(group) = token {
                        collect(group.stream(), file, &mut own, units);
                    }
                }
                units.push(own);
                at = end;
                continue;
            }
            (TokenTree::Ident(word), _) => {
                unit.names.insert(word.to_string());
            }
            (TokenTree::Literal(literal), _) => {
                let raw = literal.to_string();
                if raw.starts_with('"') || raw.starts_with('r') {
                    unit.literals.push(raw);
                }
            }
            (TokenTree::Group(group), _) => collect(group.stream(), file, unit, units),
            (TokenTree::Punct(_), _) => {}
        }
        at += 1;
    }
}

/// The production units of every file of `sources`, one extra unit per file for what lies
/// outside any function.
fn production_units(sources: Vec<ProductionSource>) -> Vec<(String, Unit)> {
    let mut all = Vec::new();
    for ProductionSource { relative, tokens } in sources {
        let mut outside = Unit::new(format!("{relative}::(outside functions)"));
        let mut units = Vec::new();
        collect(tokens, &relative, &mut outside, &mut units);
        for unit in units.into_iter().chain([outside]) {
            all.push((relative.clone(), unit));
        }
    }
    all
}

/// What a source set holds that this guard judges.
struct Findings {
    writers: Vec<String>,
    violations: Vec<String>,
}

/// Judges the baseline functions: each statement that sets a run state raises the
/// counter, and its function owes `run_change`.
fn judge_baseline(files: &[(String, String)]) -> Findings {
    let mut found = Findings {
        writers: Vec::new(),
        violations: Vec::new(),
    };
    for (file, text) in files {
        for (name, function) in sql_functions(text) {
            let owes = compact_sql(&function).contains("PERENNIAL_OWE_RUN_CHANGE(");
            for statement in function.split(';') {
                let compact = compact_sql(statement);
                if !sets_run_state(&compact) {
                    continue;
                }
                let place = format!("{file}::{name}");
                found.writers.push(place.clone());
                if !compact.contains(RAISE) {
                    found.violations.push(format!(
                        "{place}: sets the state and does not raise state_change_seq"
                    ));
                }
                if !owes {
                    found.violations.push(format!(
                        "{place}: sets the state and does not owe run_change"
                    ));
                }
            }
        }
    }
    found
}

/// Judges the production Rust units the same way. The composed writer file is
/// judged as one unit.
fn judge_rust(units: &[(String, Unit)]) -> Findings {
    let mut found = Findings {
        writers: Vec::new(),
        violations: Vec::new(),
    };
    let mut composed_raises = false;
    let mut composed_owes = false;
    for (file, unit) in units {
        let raises = unit
            .literals
            .iter()
            .any(|lit| compact_sql(lit).contains(RAISE));
        let owes = unit
            .names
            .iter()
            .any(|name| OWE_RUN_CHANGE_NAMES.contains(&name.as_str()))
            || unit
                .literals
                .iter()
                .any(|lit| compact_sql(lit).contains("PERENNIAL_OWE_RUN_CHANGE("));
        if file == COMPOSED_WRITER_FILE {
            composed_raises |= raises;
            composed_owes |= owes;
        }
        for literal in &unit.literals {
            if !sets_run_state(&compact_sql(literal)) {
                continue;
            }
            found.writers.push(unit.place.clone());
            if !compact_sql(literal).contains(RAISE) {
                found.violations.push(format!(
                    "{}: sets the state and does not raise state_change_seq",
                    unit.place
                ));
            }
            if !owes {
                found.violations.push(format!(
                    "{}: sets the state and does not owe run_change",
                    unit.place
                ));
            }
        }
    }
    found.writers.push(COMPOSED_WRITER_FILE.to_owned());
    if !composed_raises {
        found.violations.push(format!(
            "{COMPOSED_WRITER_FILE}: no statement raises state_change_seq"
        ));
    }
    if !composed_owes {
        found.violations.push(format!(
            "{COMPOSED_WRITER_FILE}: no function owes run_change"
        ));
    }
    found
}

fn baseline_files(baseline_dir: &Path) -> Vec<(String, String)> {
    let mut paths: Vec<PathBuf> = fs::read_dir(baseline_dir)
        .expect("read core/store/baseline")
        .map(|entry| entry.expect("a directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "sql"))
        .collect();
    paths.sort();
    paths
        .into_iter()
        .map(|path| {
            let name = path
                .file_name()
                .expect("a file name")
                .to_string_lossy()
                .into_owned();
            (
                name,
                fs::read_to_string(&path).expect("read a baseline file"),
            )
        })
        .collect()
}

#[test]
fn every_statement_that_sets_the_state_of_a_workflow_run_raises_the_counter_and_owes_the_notice() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let baseline = judge_baseline(&baseline_files(&manifest.join("store/baseline")));
    let rust = judge_rust(&production_units(production_sources_of_the_core()));
    assert!(
        baseline.writers.len() >= 6,
        "the scan found {} baseline writers: {:?}",
        baseline.writers.len(),
        baseline.writers
    );
    assert!(
        rust.writers.len() >= 2,
        "the scan found {} Rust writers: {:?}",
        rust.writers.len(),
        rust.writers
    );
    let mut violations = baseline.violations;
    violations.extend(rust.violations);
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn a_baseline_writer_with_no_raise_or_no_notice_is_found() {
    let writer = "CREATE FUNCTION perennial_demo(p uuid) RETURNS void AS $$\n\
        BEGIN EXECUTE format('UPDATE %I SET state = 4::smallint WHERE id = $1', v_run_leaf);\n\
        END; $$;";
    let found = judge_baseline(&[("demo.sql".to_owned(), writer.to_owned())]);
    assert_eq!(found.writers, vec!["demo.sql::perennial_demo"]);
    assert_eq!(found.violations.len(), 2, "{:?}", found.violations);
    let raising = writer.replace(
        "state = 4::smallint",
        "state = 4::smallint, state_change_seq = state_change_seq + 1",
    );
    let found = judge_baseline(&[("demo.sql".to_owned(), raising)]);
    assert_eq!(found.violations.len(), 1, "{:?}", found.violations);
    let whole = writer
        .replace(
            "state = 4::smallint",
            "state = 4::smallint, state_change_seq = state_change_seq + 1",
        )
        .replace("END;", "PERFORM perennial_owe_run_change(p); END;");
    let found = judge_baseline(&[("demo.sql".to_owned(), whole)]);
    assert!(found.violations.is_empty(), "{:?}", found.violations);
}

#[test]
fn a_rust_writer_with_no_raise_or_no_notice_is_found() {
    let source = r#"
        async fn bare() { let _ = "UPDATE perennial.{run_leaf} SET state = 2::smallint WHERE id = $1 AND retention_class_id = $2"; }
        async fn whole() {
            let _ = "UPDATE perennial.{run_leaf} SET state = 2::smallint, state_change_seq = state_change_seq + 1 WHERE id = $1 AND retention_class_id = $2";
            owe_run_change_in().await;
        }
        async fn on_steps() { let _ = "UPDATE perennial.{steps_leaf} SET state = 4 WHERE workflow_run_id = $1"; }
    "#;
    let mut outside = Unit::new("demo::(outside functions)".to_owned());
    let mut units = Vec::new();
    collect(
        TokenStream::from_str(source).expect("lex"),
        "demo.rs",
        &mut outside,
        &mut units,
    );
    let named: Vec<(String, Unit)> = units
        .into_iter()
        .map(|unit| ("demo.rs".to_owned(), unit))
        .collect();
    let found = judge_rust(&named);
    let demo: Vec<&String> = found
        .violations
        .iter()
        .filter(|text| text.contains("demo.rs"))
        .collect();
    assert_eq!(demo.len(), 2, "{demo:?}");
    assert!(demo.iter().all(|text| text.contains("::bare:")), "{demo:?}");
}
