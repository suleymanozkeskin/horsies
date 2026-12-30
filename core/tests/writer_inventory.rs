//! Structural inventory guard over task-run terminal and retry writers.
//!
//! Enforces four invariants statically across `core/store/baseline/*.sql` and the
//! active production module tree of `core/src/`, and verifies the installed
//! PostgreSQL catalog on a live baseline database:
//!
//! 1. Only `perennial_end_task_run_batch` in `core/store/baseline/0004_task_functions.sql`
//!    executes `INSERT INTO perennial_task_run_ends` in SQL, and only
//!    `durable/inline_step.rs` inserts directly into an
//!    `ends_leaf` in production Rust (for inline step success), paired with
//!    `perennial_feed_pending` via `perennial_feed_event(...)` in the same
//!    statement.
//! 2. Only `perennial_end_task_run_batch` in `core/store/baseline/0004_task_functions.sql`
//!    executes `INSERT INTO perennial_task_run_superseded_attempts`.
//! 3. `perennial_attempt_queue` CHECK admits only non-terminal states `1..7`
//!    (`state IN (1, 2, 3, 4, 5, 6, 7)`).
//! 4. Every `INSERT INTO perennial_task_runs`, `INSERT INTO perennial_task_run_ends`,
//!    or `INSERT INTO perennial_task_run_superseded_attempts` in
//!    `core/store/baseline/0004_task_functions.sql` pairs with
//!    `INSERT INTO perennial_feed_pending` in the same SQL statement.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use crate::core_crates::core_crates;
use crate::test_database;

/// Installs the embedded 0.9.0 compact baseline into the test template, in
/// the schema `perennial`, as the installer does: the schema is the search path
/// of this test connection while the baseline files run.
pub(crate) async fn install_template(url: &str) {
    let client = test_database::connect(url).await;
    client
        .batch_execute("CREATE SCHEMA perennial; SET search_path = perennial, pg_temp")
        .await
        .unwrap_or_else(|err| panic!("create the schema perennial: {err}"));
    for (name, sql) in perennial_core::BASELINE_SQL_FILE_TEXTS {
        client
            .batch_execute(sql)
            .await
            .unwrap_or_else(|err| panic!("install baseline file {name}: {err}"));
    }
}

/// Remove `-- ...` SQL single-line comments while preserving newlines.
fn strip_sql_line_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    for line in sql.lines() {
        let code = match line.find("--") {
            Some(idx) => &line[..idx],
            None => line,
        };
        out.push_str(code);
        out.push('\n');
    }
    out
}

/// Normalize whitespace, ASCII case and the schema qualifier `perennial.` so SQL
/// pattern checks cannot be bypassed by line breaks, extra spaces, casing, or
/// a name with or without its schema.
fn compact_sql(sql: &str) -> String {
    strip_sql_line_comments(sql)
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect::<String>()
        .to_ascii_uppercase()
        .replace("PERENNIAL.PERENNIAL_", "PERENNIAL_")
}

/// Split a SQL file into `(function_name, full_function_sql)` segments for each
/// `CREATE [OR REPLACE] FUNCTION <name>(...) ... ;` definition.
fn extract_sql_functions(sql: &str) -> Vec<(String, String)> {
    let stripped = strip_sql_line_comments(sql);
    let upper = stripped.to_ascii_uppercase();
    let mut results = Vec::new();
    let mut cursor = 0;

    while let Some(rel) = upper[cursor..].find("CREATE FUNCTION ") {
        let start = cursor + rel;
        let name_start = start + "CREATE FUNCTION ".len();
        let rest_raw = &stripped[name_start..];
        let name_end = rest_raw
            .find('(')
            .expect("CREATE FUNCTION must have an argument list");
        let fn_name = rest_raw[..name_end].trim().to_owned();

        // Advance to the next `CREATE FUNCTION ` or end of file.
        let search_from = name_start + name_end;
        let next_start = upper[search_from..]
            .find("CREATE FUNCTION ")
            .map_or(stripped.len(), |offset| search_from + offset);

        results.push((fn_name, stripped[start..next_start].to_owned()));
        cursor = next_start;
    }

    results
}

/// Split a PL/pgSQL function body into SQL statements by `;`.
fn split_statements(sql: &str) -> Vec<&str> {
    sql.split(';').collect()
}

/// Check if an attribute token stream is a `#[cfg(test)]` or `#[cfg(all(test, ...))]` gate, or the
/// gate of a fixture that is open to the tests of another crate.
fn is_cfg_test_attr(attr_tokens: &str) -> bool {
    let compact: String = attr_tokens.chars().filter(|c| !c.is_whitespace()).collect();
    compact == "cfg(test)"
        || compact == "cfg(any(test,feature=\"test-support\"))"
        || compact.starts_with("cfg(all(test,")
}

/// Extract production (non-`#[cfg(test)]`) source text and active out-of-line
/// `mod` declarations from a Rust file by lexing with `proc-macro2`.
fn scan_production_rust_tokens(
    stream: TokenStream,
    file: &Path,
    production_literals: &mut Vec<String>,
    child_modules: &mut Vec<PathBuf>,
) {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    let mut i = 0;
    let mut pending_cfg_test = false;
    let mut pending_path_attr: Option<String> = None;

    while i < tokens.len() {
        // Attributes: `# [ ... ]` or `# ! [ ... ]`
        if let TokenTree::Punct(p) = &tokens[i] {
            if p.as_char() == '#' {
                if let Some(TokenTree::Group(g)) = tokens.get(i + 1) {
                    if g.delimiter() == Delimiter::Bracket {
                        let attr_text = g.stream().to_string();
                        if is_cfg_test_attr(&attr_text) {
                            pending_cfg_test = true;
                        }
                        if let Some(path) = extract_path_attr(&attr_text) {
                            pending_path_attr = Some(path);
                        }
                        i += 2;
                        continue;
                    }
                }
                if matches!(tokens.get(i + 1), Some(TokenTree::Punct(q)) if q.as_char() == '!') {
                    if let Some(TokenTree::Group(g)) = tokens.get(i + 2) {
                        if g.delimiter() == Delimiter::Bracket {
                            i += 3;
                            continue;
                        }
                    }
                }
            }
        }

        // Skip visibility qualifiers while preserving pending attributes.
        if let TokenTree::Ident(ident) = &tokens[i] {
            let word = ident.to_string();
            if matches!(
                word.as_str(),
                "pub" | "async" | "unsafe" | "extern" | "default" | "const" | "static"
            ) {
                if word == "pub"
                    && matches!(
                        tokens.get(i + 1),
                        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis
                    )
                {
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }

            if word == "mod" {
                if let Some(TokenTree::Ident(mod_name)) = tokens.get(i + 1) {
                    let name = mod_name.to_string();
                    match tokens.get(i + 2) {
                        Some(TokenTree::Punct(semi)) if semi.as_char() == ';' => {
                            if !pending_cfg_test {
                                let resolved =
                                    resolve_module_file(file, &name, pending_path_attr.as_deref());
                                child_modules.push(resolved);
                            }
                            pending_cfg_test = false;
                            pending_path_attr = None;
                            i += 3;
                            continue;
                        }
                        Some(TokenTree::Group(body)) if body.delimiter() == Delimiter::Brace => {
                            if !pending_cfg_test {
                                scan_production_rust_tokens(
                                    body.stream(),
                                    file,
                                    production_literals,
                                    child_modules,
                                );
                            }
                            pending_cfg_test = false;
                            pending_path_attr = None;
                            i += 3;
                            continue;
                        }
                        _ => {}
                    }
                }
            }

            // Any other top-level item gated by #[cfg(test)]: skip until terminating `;` or `{ ... }`.
            if pending_cfg_test
                && matches!(
                    word.as_str(),
                    "fn" | "struct" | "enum" | "impl" | "trait" | "type" | "use" | "macro_rules"
                )
            {
                i = skip_item(&tokens, i);
                pending_cfg_test = false;
                pending_path_attr = None;
                continue;
            }
        }

        if pending_cfg_test {
            // Skip any remaining tokens of a test-gated item.
            i = skip_item(&tokens, i);
            pending_cfg_test = false;
            pending_path_attr = None;
            continue;
        }

        pending_path_attr = None;

        match &tokens[i] {
            TokenTree::Literal(lit) => {
                let raw = lit.to_string();
                if raw.starts_with('"') || raw.starts_with("r#") || raw.starts_with("r\"") {
                    production_literals.push(raw);
                }
            }
            TokenTree::Group(group) => {
                scan_production_rust_tokens(
                    group.stream(),
                    file,
                    production_literals,
                    child_modules,
                );
            }
            TokenTree::Ident(_) | TokenTree::Punct(_) => {}
        }

        i += 1;
    }
}

fn skip_item(tokens: &[TokenTree], start: usize) -> usize {
    let mut i = start;
    while i < tokens.len() {
        match &tokens[i] {
            TokenTree::Group(g) if g.delimiter() == Delimiter::Brace => return i + 1,
            TokenTree::Punct(p) if p.as_char() == ';' => return i + 1,
            _ => i += 1,
        }
    }
    tokens.len()
}

fn extract_path_attr(attr: &str) -> Option<String> {
    let trimmed = attr.trim();
    let rest = trimmed
        .strip_prefix("path")?
        .trim()
        .strip_prefix('=')?
        .trim();
    let inner = rest.strip_prefix('"')?.strip_suffix('"')?;
    Some(inner.to_owned())
}

fn resolve_module_file(declaring_file: &Path, mod_name: &str, path_attr: Option<&str>) -> PathBuf {
    let parent = declaring_file
        .parent()
        .expect("source file has parent directory");
    if let Some(rel) = path_attr {
        return parent.join(rel);
    }
    let dir = match declaring_file.file_name().and_then(|n| n.to_str()) {
        Some("lib.rs" | "mod.rs" | "main.rs") => parent.to_path_buf(),
        _ => parent.join(
            declaring_file
                .file_stem()
                .expect("source file has file stem"),
        ),
    };
    let flat = dir.join(format!("{mod_name}.rs"));
    if flat.is_file() {
        flat
    } else {
        dir.join(mod_name).join("mod.rs")
    }
}

/// Walk the active production module tree reachable from `core/src/lib.rs`,
/// skipping `#[cfg(test)]` modules/items, `src/sql_tests/`, and `src/test_support/`.
fn active_production_rust_files(src_dir: &Path) -> Vec<(PathBuf, Vec<String>)> {
    let mut queue = vec![src_dir.join("lib.rs")];
    let mut visited = BTreeSet::new();
    let mut collected = Vec::new();

    while let Some(file) = queue.pop() {
        if !visited.insert(file.clone()) {
            continue;
        }
        let rel = file
            .strip_prefix(src_dir)
            .expect("module file under src/")
            .to_string_lossy()
            .replace('\\', "/");
        let folder = rel.split('/').next().unwrap_or_default();
        if folder == "sql_tests" || folder.ends_with("test_support") {
            continue;
        }
        let source = fs::read_to_string(&file)
            .unwrap_or_else(|err| panic!("read active module {}: {err}", file.display()));
        let stream = TokenStream::from_str(&source)
            .unwrap_or_else(|err| panic!("lex active module {}: {err}", file.display()));
        let mut literals = Vec::new();
        let mut children = Vec::new();
        scan_production_rust_tokens(stream, &file, &mut literals, &mut children);
        queue.extend(children);
        collected.push((file, literals));
    }

    collected
}

/// The literals of each active production module of the core, by the path from the source
/// folder of its crate.
fn literals_of_the_core() -> Vec<(String, Vec<String>)> {
    let mut found = Vec::new();
    for one in core_crates() {
        let source = one.source();
        for (file, literals) in active_production_rust_files(&source) {
            let relative = file
                .strip_prefix(&source)
                .expect("module file under src/")
                .to_string_lossy()
                .replace('\\', "/");
            found.push((relative, literals));
        }
    }
    found
}

/// A write named with the schema compacts to the form of a write with no
/// schema, so the scans below find it in core statements, which name the
/// schema, and in baseline functions, which do not.
#[test]
fn a_write_with_or_without_the_schema_compacts_to_one_form() {
    for sql in [
        "INSERT INTO perennial.perennial_task_run_ends (task_run_id) VALUES (uuidv7())",
        "insert  into\n  PERENNIAL.perennial_task_run_ends (task_run_id) VALUES (uuidv7())",
        "INSERT INTO perennial_task_run_ends (task_run_id) VALUES (uuidv7())",
    ] {
        assert!(
            compact_sql(sql).contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS"),
            "{sql}"
        );
    }
}

#[test]
fn static_baseline_and_rust_inventory_pins_single_task_end_writer_and_feed_pairing() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let baseline_dir = manifest_dir.join("store/baseline");

    // 1. Scan all core/store/baseline/*.sql files.
    let mut sql_files: Vec<PathBuf> = fs::read_dir(&baseline_dir)
        .expect("read core/store/baseline")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "sql"))
        .collect();
    sql_files.sort();
    assert!(
        !sql_files.is_empty(),
        "core/store/baseline must contain SQL files"
    );

    let mut ends_writers: Vec<(String, String)> = Vec::new();
    let mut superseded_writers: Vec<(String, String)> = Vec::new();
    let mut workflow_end_writers: Vec<(String, String)> = Vec::new();

    for sql_file in &sql_files {
        let file_name = sql_file
            .file_name()
            .expect("sql file name")
            .to_string_lossy()
            .to_string();
        let content = fs::read_to_string(sql_file).expect("read baseline sql");
        let functions = extract_sql_functions(&content);

        // Ensure no top-level SQL outside functions inserts into task_run_ends or superseded_attempts.
        let mut covered_len = 0_usize;
        for (fn_name, fn_sql) in &functions {
            covered_len += fn_sql.len();
            let compact = compact_sql(fn_sql);
            if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS") {
                ends_writers.push((file_name.clone(), fn_name.clone()));
            }
            if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_SUPERSEDED_ATTEMPTS") {
                superseded_writers.push((file_name.clone(), fn_name.clone()));
            }
            if compact.contains("ENDED_XACT_ID=") && file_name != "0001_schema.sql" {
                workflow_end_writers.push((file_name.clone(), fn_name.clone()));
            }
        }
        let full_compact = compact_sql(&content);
        if functions.is_empty() {
            assert!(
                !full_compact.contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS"),
                "{file_name} must not write directly to perennial_task_run_ends"
            );
            assert!(
                !full_compact.contains("INSERTINTOPERENNIAL_TASK_RUN_SUPERSEDED_ATTEMPTS"),
                "{file_name} must not write directly to perennial_task_run_superseded_attempts"
            );
        } else {
            assert!(covered_len > 0);
        }

        // Verify feed pairing in 0004_task_functions.sql: every INSERT into
        // perennial_task_runs, perennial_task_run_ends, or perennial_task_run_superseded_attempts
        // must pair with INSERT INTO perennial_feed_pending in the same SQL statement.
        if file_name == "0004_task_functions.sql" {
            for (fn_name, fn_sql) in &functions {
                for stmt in split_statements(fn_sql) {
                    let compact_stmt = compact_sql(stmt);
                    let writes_task_fact = compact_stmt.contains("INSERTINTOPERENNIAL_TASK_RUNS")
                        || compact_stmt.contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS")
                        || compact_stmt
                            .contains("INSERTINTOPERENNIAL_TASK_RUN_SUPERSEDED_ATTEMPTS");
                    if writes_task_fact {
                        assert!(
                            compact_stmt.contains("INSERTINTOPERENNIAL_FEED_PENDING")
                                && compact_stmt.contains("PERENNIAL_FEED_EVENT("),
                            "task fact insert in {file_name}::{fn_name} must write \
                             perennial_feed_pending via perennial_feed_event(...) in the same statement"
                        );
                    }
                }
            }
        }

        // Verify feed pairing in 0005_workflow_functions.sql: every fact insert
        // (perennial_workflow_runs, perennial_workflow_run_wake_ups, perennial_workflow_run_events,
        // or leaf-targeted EXECUTE writing wake_ups/events) must pair with
        // INSERT INTO perennial_feed_pending + perennial_feed_event(...) in the same statement.
        if file_name == "0005_workflow_functions.sql" {
            for (fn_name, fn_sql) in &functions {
                for stmt in split_statements(fn_sql) {
                    let compact_stmt = compact_sql(stmt);
                    let writes_workflow_fact = compact_stmt
                        .contains("INSERTINTOPERENNIAL_WORKFLOW_RUNS")
                        || compact_stmt.contains("INSERTINTOPERENNIAL_WORKFLOW_RUN_WAKE_UPS")
                        || compact_stmt.contains("INSERTINTOPERENNIAL_WORKFLOW_RUN_EVENTS")
                        || (compact_stmt.contains("INSERTINTO%I(")
                            && (compact_stmt.contains("WAKE_UP_GENERATION")
                                || compact_stmt.contains("OPERATOR_REASON")));
                    if writes_workflow_fact {
                        assert!(
                            compact_stmt.contains("INSERTINTOPERENNIAL_FEED_PENDING")
                                && compact_stmt.contains("PERENNIAL_FEED_EVENT("),
                            "workflow fact insert in {file_name}::{fn_name} must write \
                             perennial_feed_pending via perennial_feed_event(...) in the same statement"
                        );
                    }
                }
            }
        }
    }

    assert_eq!(
        ends_writers,
        vec![(
            "0004_task_functions.sql".to_owned(),
            "perennial_end_task_run_batch".to_owned()
        )],
        "only perennial_end_task_run_batch in 0004_task_functions.sql may write to perennial_task_run_ends"
    );
    assert_eq!(
        superseded_writers,
        vec![(
            "0004_task_functions.sql".to_owned(),
            "perennial_end_task_run_batch".to_owned()
        )],
        "only perennial_end_task_run_batch in 0004_task_functions.sql may write to perennial_task_run_superseded_attempts"
    );
    assert_eq!(
        workflow_end_writers,
        vec![(
            "0005_workflow_functions.sql".to_owned(),
            "perennial_end_workflow_run".to_owned()
        )],
        "only perennial_end_workflow_run in 0005_workflow_functions.sql may set ended_xact_id on perennial_workflow_runs"
    );

    // 2. Verify perennial_attempt_queue and perennial_wake_up_queue CHECK constraints in 0001_schema.sql.
    let schema_sql = fs::read_to_string(baseline_dir.join("0001_schema.sql"))
        .expect("read core/store/baseline/0001_schema.sql");
    let compact_schema = compact_sql(&schema_sql);
    assert!(
        compact_schema.contains("CONSTRAINTPERENNIAL_ATTEMPT_QUEUE_STATE_KNOWNCHECK(STATEIN(1,2,3,4,5,6,7))"),
        "perennial_attempt_queue_state_known CHECK in 0001_schema.sql must admit only non-terminal states 1..7"
    );
    assert!(
        compact_schema.contains("CONSTRAINTPERENNIAL_WAKE_UP_QUEUE_STATE_KNOWNCHECK(STATEIN(1,2,6,7))"),
        "perennial_wake_up_queue_state_known CHECK in 0001_schema.sql must admit only non-terminal states 1, 2, 6, 7"
    );

    // 3. Scan active production Rust modules of the core: zero direct inserts.
    let active_files = literals_of_the_core();
    assert!(
        active_files.len() > 20,
        "expected to walk the active module tree of the core, found only {} files",
        active_files.len()
    );

    let mut rust_ends_violations = Vec::new();
    let mut rust_ends_leaf_writers = BTreeSet::new();
    let mut rust_leaf_feed_violations = Vec::new();
    let mut rust_superseded_violations = Vec::new();
    let mut rust_workflow_end_violations = Vec::new();
    for (rel, literals) in &active_files {
        for lit in literals {
            let compact = compact_sql(lit);
            if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS") {
                rust_ends_violations.push(rel.clone());
            }
            let writes_ends_leaf = compact.contains("INSERTINTOPERENNIAL.{ENDS_LEAF}");
            let writes_task_runs_leaf = compact.contains("INSERTINTOPERENNIAL.{TASK_RUNS_LEAF}");
            if writes_ends_leaf {
                rust_ends_leaf_writers.insert(rel.clone());
            }
            if (writes_ends_leaf || writes_task_runs_leaf)
                && !(compact.contains("INSERTINTOPERENNIAL_FEED_PENDING")
                    && compact.contains("PERENNIAL_FEED_EVENT("))
            {
                rust_leaf_feed_violations.push(rel.clone());
            }
            if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_SUPERSEDED_ATTEMPTS") {
                rust_superseded_violations.push(rel.clone());
            }
            if compact.contains("ENDED_XACT_ID=") && compact.contains("UPDATE") {
                rust_workflow_end_violations.push(rel.clone());
            }
        }
    }

    assert!(
        rust_ends_violations.is_empty(),
        "production Rust code must never write directly to perennial_task_run_ends; \
         call perennial_end_task_run instead. Violations: {rust_ends_violations:?}"
    );
    assert_eq!(
        rust_ends_leaf_writers,
        BTreeSet::from(["durable/inline_step.rs".to_owned()]),
        "only durable/inline_step.rs may insert directly into an ends_leaf"
    );
    assert!(
        rust_leaf_feed_violations.is_empty(),
        "every direct task_runs_leaf or ends_leaf insert in production Rust must pair with \
         perennial_feed_pending via perennial_feed_event(...) in the same statement. Violations: \
         {rust_leaf_feed_violations:?}"
    );
    assert!(
        rust_superseded_violations.is_empty(),
        "production Rust code must never write directly to perennial_task_run_superseded_attempts; \
         call perennial_end_task_run instead. Violations: {rust_superseded_violations:?}"
    );
    assert!(
        rust_workflow_end_violations.is_empty(),
        "production Rust code must never write directly to perennial_workflow_runs.ended_xact_id; \
         call perennial_end_workflow_run instead. Violations: {rust_workflow_end_violations:?}"
    );
}

/// Whether the compact statement `compact` updates or deletes a wake-up
/// record: by its table name, or by a leaf name that a format places
/// (`%I`, or a leaf variable of the Rust code) with a column of the record
/// table in its `SET` list.
fn changes_a_wake_up_record(compact: &str) -> bool {
    let by_name = compact.contains("UPDATEPERENNIAL_WORKFLOW_RUN_WAKE_UPS")
        || compact.contains("DELETEFROMPERENNIAL_WORKFLOW_RUN_WAKE_UPS")
        || compact.contains("TRUNCATEPERENNIAL_WORKFLOW_RUN_WAKE_UPS");
    let by_leaf = (compact.contains("UPDATE%I")
        || compact.contains("UPDATEPERENNIAL.{WAKE_UPS_LEAF}")
        || compact.contains("DELETEFROM%I")
        || compact.contains("DELETEFROMPERENNIAL.{WAKE_UPS_LEAF}"))
        && (compact.contains("ENDED_HOW=")
            || compact.contains("STEPS_RECORDED=")
            || compact.contains("EXIT_KIND=")
            || compact.contains("{WAKE_UPS_LEAF}"));
    by_name || by_leaf
}

/// The wake-up records are facts written once: no baseline function and no
/// production Rust statement updates or deletes one (the retention drop
/// drops a whole leaf, which is no statement on its rows).
#[test]
fn no_statement_updates_or_deletes_a_wake_up_record() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let baseline_dir = manifest_dir.join("store/baseline");
    let mut sql_files: Vec<PathBuf> = fs::read_dir(&baseline_dir)
        .expect("read core/store/baseline")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "sql"))
        .collect();
    sql_files.sort();
    let mut changes = Vec::new();
    for sql_file in &sql_files {
        let content = fs::read_to_string(sql_file).expect("read baseline sql");
        for statement in split_statements(&content) {
            if changes_a_wake_up_record(&compact_sql(statement)) {
                changes.push(format!("{}: {}", sql_file.display(), statement.trim()));
            }
        }
    }
    for (path, literals) in literals_of_the_core() {
        for literal in literals {
            if changes_a_wake_up_record(&compact_sql(&literal)) {
                changes.push(format!("{path}: {literal}"));
            }
        }
    }
    assert!(
        changes.is_empty(),
        "a wake-up record is changed: {changes:#?}"
    );
    for refused in [
        "UPDATE perennial.perennial_workflow_run_wake_ups SET ended_how = 1",
        "DELETE FROM perennial_workflow_run_wake_ups WHERE workflow_run_id = $1",
        "UPDATE %I SET exit_kind = 1 WHERE workflow_run_id = $1",
        "DELETE FROM perennial.{wake_ups_leaf} WHERE workflow_run_id = $1",
    ] {
        assert!(changes_a_wake_up_record(&compact_sql(refused)), "{refused}");
    }
}

#[tokio::test]
async fn postgres_catalog_pins_single_end_writer_and_non_terminal_attempt_queue_check() {
    let database = crate::installed_database::installed_database().await;
    let client = database.client();

    let rows = client
        .query(
            "SELECT p.proname::text AS proname,
                    pg_get_functiondef(p.oid) AS definition
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'perennial' AND p.prokind = 'f'
             ORDER BY p.proname",
            &[],
        )
        .await
        .expect("read the functions of the schema perennial from pg_proc");

    let mut ends_writers = Vec::new();
    let mut superseded_writers = Vec::new();
    let mut workflow_end_writers = Vec::new();
    for row in rows {
        let name: String = row.get("proname");
        let definition: String = row.get("definition");
        let compact = compact_sql(&definition);
        if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS") {
            ends_writers.push(name.clone());
        }
        if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_SUPERSEDED_ATTEMPTS") {
            superseded_writers.push(name.clone());
        }
        if compact.contains("ENDED_XACT_ID=") {
            workflow_end_writers.push(name);
        }
    }

    assert_eq!(
        ends_writers,
        vec!["perennial_end_task_run_batch".to_owned()]
    );
    assert_eq!(
        superseded_writers,
        vec!["perennial_end_task_run_batch".to_owned()]
    );
    assert_eq!(
        workflow_end_writers,
        vec!["perennial_end_workflow_run".to_owned()]
    );

    // Verify the live rule on perennial_attempt_queue admits only states 1..7: the row rule function of
    // the table holds the rule, and refuses a row that breaks it under the name of its constraint.
    let state_rules: String = client
        .query_one(
            "SELECT p.prosrc AS source
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'perennial'
               AND p.proname = 'perennial_attempt_queue_row_rules'",
            &[],
        )
        .await
        .expect("read the row rule function of perennial_attempt_queue")
        .get("source");

    let compact_rules = compact_sql(&state_rules);
    assert!(
        compact_rules.contains(
            "IFNOT(STATEIN(1,2,3,4,5,6,7))THENRAISEEXCEPTIONUSINGERRCODE='CHECK_VIOLATION',\
             SCHEMA='PERENNIAL',TABLE='PERENNIAL_ATTEMPT_QUEUE',CONSTRAINT='PERENNIAL_ATTEMPT_QUEUE_STATE_KNOWN'"
        ),
        "the rule perennial_attempt_queue_state_known must restrict state to 1..7; got:\n{state_rules}"
    );

    // Verify the live rule on perennial_wake_up_queue admits only states 1, 2, 6, 7, in the same way.
    let wake_rules: String = client
        .query_one(
            "SELECT p.prosrc AS source
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'perennial'
               AND p.proname = 'perennial_wake_up_queue_row_rules'",
            &[],
        )
        .await
        .expect("read the row rule function of perennial_wake_up_queue")
        .get("source");

    let compact_wake_rules = compact_sql(&wake_rules);
    assert!(
        compact_wake_rules.contains(
            "IFNOT(STATEIN(1,2,6,7))THENRAISEEXCEPTIONUSINGERRCODE='CHECK_VIOLATION',\
             SCHEMA='PERENNIAL',TABLE='PERENNIAL_WAKE_UP_QUEUE',CONSTRAINT='PERENNIAL_WAKE_UP_QUEUE_STATE_KNOWN'"
        ),
        "the rule perennial_wake_up_queue_state_known must restrict state to 1, 2, 6, 7; got:\n{wake_rules}"
    );
}
