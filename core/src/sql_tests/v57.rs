//! PostgreSQL verification suites for the 0.9.0 baseline schema
//! (`core/baseline/0001_schema.sql`, `core/baseline/0002_compact_checks.sql`
//! and `core/baseline/0002_row_rules.sql`).
//!
//! Each test creates an isolated empty database ([`TestDatabase::create_empty`]),
//! applies the baseline schema (plus the two generated layers, the compact
//! CHECKs and the row rule functions, and the setup fixtures
//! required by that suite), and runs the embedded SQL suite directly over
//! `tokio-postgres` through a minimal psql-subset runner (supporting `\set`,
//! `\pset`, `\echo`, `\if :{?var}` / `\else` / `\endif`, `\ir`, `\gset`, and
//! `:var` / `:'var'` substitution). No external `psql` binary is required.

use std::collections::HashMap;

use tokio_postgres::SimpleQueryMessage;

use super::harness::{describe, Session};
use crate::db::HORSIES_SCHEMA;
use crate::test_support::TestDatabase;

mod feed;
mod purge;
mod races;

const SCHEMA_SQL: &str = include_str!("../../baseline/0001_schema.sql");
const COMPACT_CHECKS_SQL: &str = include_str!("../../baseline/0002_compact_checks.sql");
const ROW_RULES_SQL: &str = include_str!("../../baseline/0002_row_rules.sql");

// Setup fixtures and shared helper libraries.
const CHECK_PROOF_LIB_SQL: &str = include_str!("cases/v57/check_proof_lib.sql");
const V57_SETUP_SQL: &str = include_str!("cases/v57/v57_setup.sql");
const V57_COMPAT_SQL: &str = include_str!("cases/v57/v57_compat.sql");
const TEST_CLOCK_INSTALL_SQL: &str = include_str!("cases/v57/test_clock_install.sql");
const PATHS_V57_NEW_SQL: &str = include_str!("cases/v57/paths_v57_new.sql");
const PATHS_V57_LIB_SQL: &str = include_str!("cases/v57/paths_v57_lib.sql");
const PATHS_V57_PART_SQL: &str = include_str!("cases/v57/paths_v57_part.sql");
const PATHS_V56_NEW_ON_V57_SQL: &str = include_str!("cases/v57/paths_v56_new_on_v57.sql");

// Runnable test suites.
const DDL_CHECK_SQL: &str = include_str!("cases/v57/ddl_check_v57.sql");
const CORRECTNESS_SQL: &str = include_str!("cases/v57/correctness_v57.sql");
const PLANS_SQL: &str = include_str!("cases/v57/plans_v57.sql");
const PLANS_EQUIV_SQL: &str = include_str!("cases/v57/plans_equiv_v57.sql");
const AMENDMENTS_V57_SQL: &str = include_str!("cases/v57/amendments_v57.sql");
const AMENDMENTS_V53_SQL: &str = include_str!("cases/v57/amendments_v53_on_v57.sql");
const AMENDMENTS_V54_SQL: &str = include_str!("cases/v57/amendments_v54_on_v57.sql");
const AMENDMENTS_V55_SQL: &str = include_str!("cases/v57/amendments_v55_on_v57.sql");
const AMENDMENTS_V56_SQL: &str = include_str!("cases/v57/amendments_v56_on_v57.sql");
const ALTERNATIVES_SQL: &str = include_str!("cases/v57/alternatives_v57.sql");
const COMPACT_CHECKS_PROOF_SQL: &str = include_str!("cases/v57/compact_checks_proof.sql");
const ROW_RULES_PROOF_SQL: &str = include_str!("cases/v57/row_rules_proof.sql");

/// Expected case counts for every baseline SQL suite.
const EXPECTED_DDL_CASES: usize = 1391;
const EXPECTED_DDL_WIDTH_CASES: usize = 122;
const EXPECTED_DDL_WIDTH_ROWS: usize = 94;
const EXPECTED_CORRECTNESS_CHECKS: usize = 166;
const EXPECTED_PLAN_COUNT: usize = 234;
const EXPECTED_PLAN_REMOVED: usize = 14;
const EXPECTED_CLOCK_READS: usize = 46;
const EXPECTED_AMENDMENTS_V57_CHECKS: usize = 120;
const EXPECTED_AMENDMENTS_V53_CHECKS: usize = 79;
const EXPECTED_AMENDMENTS_V54_CHECKS: usize = 40;
const EXPECTED_AMENDMENTS_V55_CHECKS: usize = 60;
const EXPECTED_AMENDMENTS_V56_CHECKS: usize = 69;
const EXPECTED_ALTERNATIVES_CHECKS: usize = 52;
const EXPECTED_TOTAL_CHECKS: usize = 290;
const EXPECTED_COMPACT_CHANGED_CHECKS: usize = 108;
const EXPECTED_COMPACT_UNCHANGED_CHECKS: usize = 182;
/// The tables whose CHECKs are the rules of a row rule function
/// (`0002_row_rules.sql`), and the rules of these functions together.
const EXPECTED_ROW_RULE_TABLES: usize = 10;
const EXPECTED_ROW_RULES: usize = 76;
/// Objects of the schema `horsies` after the baseline files `0001` and `0002`,
/// counted from the catalog by `v57_baseline_object_counts`: the foreign keys,
/// the tables with the partitioned parents, the indexes with the partitioned
/// ones, and every relation (the tables, the indexes and the sequences).
const EXPECTED_FOREIGN_KEYS: i64 = 32;
const EXPECTED_TABLES: i64 = 66;
const EXPECTED_INDEXES: i64 = 124;
const EXPECTED_RELATIONS: i64 = 201;

/// Compatibility `uuidv7()` polyfill installed only on PostgreSQL < 18
/// (PostgreSQL 18 provides built-in `uuidv7()`).
const UUIDV7_COMPAT_POLYFILL_SQL: &str = r#"
CREATE OR REPLACE FUNCTION uuidv7() RETURNS uuid LANGUAGE sql VOLATILE AS $$
    SELECT (
        lpad(to_hex((extract(epoch FROM clock_timestamp()) * 1000)::bigint), 12, '0')
        || '7'
        || substr(md5(random()::text || clock_timestamp()::text), 1, 3)
        || to_hex(8 + (floor(random() * 4))::int)
        || substr(md5(random()::text || pg_backend_pid()::text), 1, 15)
    )::uuid
$$;
"#;

/// Setup fixture profile applied before a suite runs.
#[derive(Clone, Copy)]
enum SetupMode {
    /// Only `0001_schema.sql`, optionally followed by the two generated
    /// layers of the compact form (`0002_compact_checks.sql`, then
    /// `0002_row_rules.sql`).
    Bare { apply_compact: bool },
    /// `0001_schema.sql` + `0002_compact_checks.sql` + `0002_row_rules.sql` + `v57_setup.sql`
    /// (`leaf_days=3`, `steps_ff=63`).
    Setup,
    /// `Setup` + `v57_compat.sql`.
    Full,
}

/// Looks up an `\ir <name>` target embedded via `include_str!`.
fn lookup_include(name: &str) -> &'static str {
    match name {
        "paths_v57_new.sql" => PATHS_V57_NEW_SQL,
        "test_clock_install.sql" => TEST_CLOCK_INSTALL_SQL,
        "paths_v57_lib.sql" => PATHS_V57_LIB_SQL,
        "paths_v57_part.sql" => PATHS_V57_PART_SQL,
        "paths_v56_new_on_v57.sql" => PATHS_V56_NEW_ON_V57_SQL,
        "check_proof_lib.sql" => CHECK_PROOF_LIB_SQL,
        other => panic!("unsupported \\ir include in v57 SQL suite: {other}"),
    }
}

/// Branch tracking for `\if :{?var}` / `\else` / `\endif`.
#[derive(Clone, Copy)]
struct IfBranch {
    parent_active: bool,
    active: bool,
    seen_else: bool,
}

/// Output captured from running a SQL suite through [`ScriptRunner`].
struct ScriptOutput {
    /// First-column text value of every row returned by non-`\gset` queries.
    first_col_rows: Vec<String>,
    /// Server `RAISE NOTICE` messages captured on the session.
    notices: Vec<String>,
}

impl ScriptOutput {
    /// Counts all `CHECK ok` results emitted either as query rows or as `RAISE NOTICE`.
    fn check_ok_count(&self) -> usize {
        let from_rows = self
            .first_col_rows
            .iter()
            .filter(|line| line.starts_with("CHECK ok"))
            .count();
        let from_notices = self
            .notices
            .iter()
            .filter(|line| line.starts_with("CHECK ok"))
            .count();
        from_rows + from_notices
    }
}

/// Stateful runner for the psql subset used by the v57 SQL suites.
struct ScriptRunner<'a> {
    session: &'a Session,
    vars: HashMap<String, String>,
    first_col_rows: Vec<String>,
}

impl<'a> ScriptRunner<'a> {
    fn new(session: &'a Session, initial_vars: &[(&str, &str)]) -> Self {
        let vars = initial_vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Self {
            session,
            vars,
            first_col_rows: Vec::new(),
        }
    }

    async fn run_named(&mut self, name: &str, text: &str) {
        self.execute_script(name, text).await;
    }

    fn finish(self) -> ScriptOutput {
        let notices = self.session.notices_after("");
        ScriptOutput {
            first_col_rows: self.first_col_rows,
            notices,
        }
    }

    fn execute_script<'b>(
        &'b mut self,
        name: &'b str,
        text: &'b str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'b>> {
        Box::pin(async move {
            let mut if_stack: Vec<IfBranch> = Vec::new();
            let mut in_sq = false;
            let mut in_dq = false;
            let mut block_depth: usize = 0;
            let mut dollar_tag: Option<String> = None;
            let mut cur_stmt = String::new();

            for (idx, line) in text.lines().enumerate() {
                let lineno = idx + 1;
                let at_top = !in_sq && !in_dq && block_depth == 0 && dollar_tag.is_none();
                let trimmed = line.trim_start();

                if at_top && trimmed.starts_with('\\') {
                    let mut parts = trimmed.split_whitespace();
                    let cmd = parts.next().unwrap_or("");
                    match cmd {
                        "\\if" => {
                            let parent_active = if_stack.iter().all(|b| b.active);
                            let cond = parts.next().unwrap_or("");
                            let var = cond
                                .strip_prefix(":{?")
                                .and_then(|s| s.strip_suffix('}'))
                                .unwrap_or_else(|| {
                                    panic!("{name}:{lineno}: unsupported \\if condition: {cond}")
                                });
                            let active = parent_active && self.vars.contains_key(var);
                            if_stack.push(IfBranch {
                                parent_active,
                                active,
                                seen_else: false,
                            });
                            continue;
                        }
                        "\\else" => {
                            let top = if_stack.last_mut().unwrap_or_else(|| {
                                panic!("{name}:{lineno}: \\else without matching \\if")
                            });
                            assert!(
                                !top.seen_else,
                                "{name}:{lineno}: duplicate \\else in \\if block"
                            );
                            top.seen_else = true;
                            top.active = top.parent_active && !top.active;
                            continue;
                        }
                        "\\endif" => {
                            let _ = if_stack.pop().unwrap_or_else(|| {
                                panic!("{name}:{lineno}: \\endif without matching \\if")
                            });
                            continue;
                        }
                        _ => {}
                    }

                    if !if_stack.iter().all(|b| b.active) {
                        continue;
                    }

                    match cmd {
                        "\\set" => {
                            if let Some(var) = parts.next() {
                                if var != "ON_ERROR_STOP" && var != "VERBOSITY" {
                                    let val = parts.collect::<Vec<_>>().join(" ");
                                    self.vars.insert(var.to_owned(), val);
                                }
                            }
                            continue;
                        }
                        "\\pset" | "\\echo" => continue,
                        "\\ir" | "\\i" => {
                            assert!(
                                !has_non_comment_sql(&cur_stmt),
                                "{name}:{lineno}: unterminated SQL before {cmd}"
                            );
                            cur_stmt.clear();
                            let target = parts.next().unwrap_or_else(|| {
                                panic!("{name}:{lineno}: missing filename for {cmd}")
                            });
                            let included = lookup_include(target);
                            self.execute_script(target, included).await;
                            continue;
                        }
                        other => panic!("{name}:{lineno}: unsupported psql meta-command: {other}"),
                    }
                }

                if !if_stack.iter().all(|b| b.active) {
                    continue;
                }

                let bytes = line.as_bytes();
                let mut i = 0;
                while i < bytes.len() {
                    if let Some(ref tag) = dollar_tag {
                        if line[i..].starts_with(tag.as_str()) {
                            cur_stmt.push_str(tag);
                            i += tag.len();
                            dollar_tag = None;
                            continue;
                        }
                        let ch = line[i..].chars().next().expect("valid UTF-8 slice");
                        cur_stmt.push(ch);
                        i += ch.len_utf8();
                        continue;
                    }
                    if block_depth > 0 {
                        if line[i..].starts_with("/*") {
                            block_depth += 1;
                            cur_stmt.push_str("/*");
                            i += 2;
                            continue;
                        }
                        if line[i..].starts_with("*/") {
                            block_depth -= 1;
                            cur_stmt.push_str("*/");
                            i += 2;
                            continue;
                        }
                        let ch = line[i..].chars().next().expect("valid UTF-8 slice");
                        cur_stmt.push(ch);
                        i += ch.len_utf8();
                        continue;
                    }
                    if in_sq {
                        if bytes[i] == b'\'' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                                cur_stmt.push_str("''");
                                i += 2;
                                continue;
                            }
                            in_sq = false;
                        }
                        let ch = line[i..].chars().next().expect("valid UTF-8 slice");
                        cur_stmt.push(ch);
                        i += ch.len_utf8();
                        continue;
                    }
                    if in_dq {
                        if bytes[i] == b'"' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                                cur_stmt.push_str("\"\"");
                                i += 2;
                                continue;
                            }
                            in_dq = false;
                        }
                        let ch = line[i..].chars().next().expect("valid UTF-8 slice");
                        cur_stmt.push(ch);
                        i += ch.len_utf8();
                        continue;
                    }
                    if line[i..].starts_with("--") {
                        cur_stmt.push_str(&line[i..]);
                        break;
                    }
                    if line[i..].starts_with("/*") {
                        block_depth += 1;
                        cur_stmt.push_str("/*");
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'\'' {
                        in_sq = true;
                        cur_stmt.push('\'');
                        i += 1;
                        continue;
                    }
                    if bytes[i] == b'"' {
                        in_dq = true;
                        cur_stmt.push('"');
                        i += 1;
                        continue;
                    }
                    if bytes[i] == b'$' {
                        if let Some(tag) = parse_dollar_tag(&line[i..]) {
                            cur_stmt.push_str(&tag);
                            i += tag.len();
                            dollar_tag = Some(tag);
                            continue;
                        }
                    }
                    if line[i..].starts_with("\\gset") {
                        assert!(
                            has_non_comment_sql(&cur_stmt),
                            "{name}:{lineno}: empty query before \\gset"
                        );
                        let expanded = expand_vars(name, lineno, &cur_stmt, &self.vars);
                        cur_stmt.clear();
                        self.run_gset(name, lineno, &expanded).await;
                        break;
                    }
                    if bytes[i] == b';' {
                        cur_stmt.push(';');
                        let expanded = expand_vars(name, lineno, &cur_stmt, &self.vars);
                        cur_stmt.clear();
                        self.exec_stmt(name, lineno, &expanded).await;
                        i += 1;
                        continue;
                    }
                    let ch = line[i..].chars().next().expect("valid UTF-8 slice");
                    cur_stmt.push(ch);
                    i += ch.len_utf8();
                }
                cur_stmt.push('\n');
            }

            assert!(if_stack.is_empty(), "{name}: unclosed \\if block");
            assert!(
                !in_sq && !in_dq && block_depth == 0 && dollar_tag.is_none(),
                "{name}: unterminated literal, comment, or dollar-quoted block"
            );
            assert!(
                !has_non_comment_sql(&cur_stmt),
                "{name}: trailing SQL statement without terminating semicolon"
            );
        })
    }

    async fn exec_stmt(&mut self, name: &str, lineno: usize, stmt: &str) {
        if !has_non_comment_sql(stmt) {
            return;
        }
        let messages = self
            .session
            .client()
            .simple_query(stmt)
            .await
            .unwrap_or_else(|err| panic!("{name}:{lineno}: {}", describe(&err)));
        for message in messages {
            if let SimpleQueryMessage::Row(row) = message {
                if let Some(val) = row.get(0) {
                    self.first_col_rows.push(val.to_owned());
                }
            }
        }
    }

    async fn run_gset(&mut self, name: &str, lineno: usize, query: &str) {
        let messages = self
            .session
            .client()
            .simple_query(query)
            .await
            .unwrap_or_else(|err| panic!("{name}:{lineno} (\\gset): {}", describe(&err)));
        let mut captured: Option<Vec<(String, String)>> = None;
        for message in messages {
            if let SimpleQueryMessage::Row(row) = message {
                assert!(
                    captured.is_none(),
                    "{name}:{lineno}: \\gset query returned more than one row"
                );
                let mut pairs = Vec::with_capacity(row.columns().len());
                for (col_idx, col) in row.columns().iter().enumerate() {
                    let val = row.get(col_idx).unwrap_or("").to_owned();
                    pairs.push((col.name().to_owned(), val));
                }
                captured = Some(pairs);
            }
        }
        let pairs =
            captured.unwrap_or_else(|| panic!("{name}:{lineno}: \\gset query returned zero rows"));
        for (col_name, val) in pairs {
            self.vars.insert(col_name, val);
        }
    }
}

/// Parses a PostgreSQL dollar-quote delimiter (`$$` or `$ident$`) at the start of `s`.
fn parse_dollar_tag(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    if bytes.first().copied() != Some(b'$') {
        return None;
    }
    if bytes.get(1).copied() == Some(b'$') {
        return Some("$$".to_owned());
    }
    let first = bytes.get(1).copied()?;
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    let mut j = 2;
    while j < bytes.len() {
        let b = bytes[j];
        if b == b'$' {
            return Some(s[..=j].to_owned());
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        j += 1;
    }
    None
}

/// Returns true iff `sql` contains at least one non-whitespace token outside `--` comments.
fn has_non_comment_sql(sql: &str) -> bool {
    sql.lines().any(|line| {
        let code = match line.split_once("--") {
            Some((before, _)) => before,
            None => line,
        };
        !code.trim().is_empty()
    })
}

/// Expands `:var` and `:'var'` psql variables outside comments and quoted literals.
fn expand_vars(name: &str, lineno: usize, stmt: &str, vars: &HashMap<String, String>) -> String {
    let mut out = String::with_capacity(stmt.len());
    let bytes = stmt.as_bytes();
    let mut i = 0;
    let mut in_sq = false;
    let mut in_dq = false;
    let mut block_depth: usize = 0;
    let mut dollar_tag: Option<String> = None;

    while i < bytes.len() {
        if let Some(ref tag) = dollar_tag {
            if stmt[i..].starts_with(tag.as_str()) {
                out.push_str(tag);
                i += tag.len();
                dollar_tag = None;
                continue;
            }
            let ch = stmt[i..].chars().next().expect("valid UTF-8 slice");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if block_depth > 0 {
            if stmt[i..].starts_with("/*") {
                block_depth += 1;
                out.push_str("/*");
                i += 2;
                continue;
            }
            if stmt[i..].starts_with("*/") {
                block_depth -= 1;
                out.push_str("*/");
                i += 2;
                continue;
            }
            let ch = stmt[i..].chars().next().expect("valid UTF-8 slice");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if in_sq {
            if bytes[i] == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    out.push_str("''");
                    i += 2;
                    continue;
                }
                in_sq = false;
            }
            let ch = stmt[i..].chars().next().expect("valid UTF-8 slice");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if in_dq {
            if bytes[i] == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    out.push_str("\"\"");
                    i += 2;
                    continue;
                }
                in_dq = false;
            }
            let ch = stmt[i..].chars().next().expect("valid UTF-8 slice");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if stmt[i..].starts_with("--") {
            let end = stmt[i..].find('\n').map_or(bytes.len(), |rel| i + rel + 1);
            out.push_str(&stmt[i..end]);
            i = end;
            continue;
        }
        if stmt[i..].starts_with("/*") {
            block_depth += 1;
            out.push_str("/*");
            i += 2;
            continue;
        }
        if bytes[i] == b'\'' {
            in_sq = true;
            out.push('\'');
            i += 1;
            continue;
        }
        if bytes[i] == b'"' {
            in_dq = true;
            out.push('"');
            i += 1;
            continue;
        }
        if bytes[i] == b'$' {
            if let Some(tag) = parse_dollar_tag(&stmt[i..]) {
                out.push_str(&tag);
                i += tag.len();
                dollar_tag = Some(tag);
                continue;
            }
        }
        if bytes[i] == b':'
            && (i == 0 || bytes[i - 1] != b':')
            && i + 1 < bytes.len()
            && bytes[i + 1] != b':'
            && bytes[i + 1] != b'='
        {
            if bytes[i + 1] == b'\'' {
                let start = i + 2;
                let mut end = start;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                if end > start && bytes.get(end).copied() == Some(b'\'') {
                    let key = &stmt[start..end];
                    let val = vars.get(key).unwrap_or_else(|| {
                        panic!("{name}:{lineno}: undefined psql variable :'{key}'")
                    });
                    out.push('\'');
                    out.push_str(&val.replace('\'', "''"));
                    out.push('\'');
                    i = end + 1;
                    continue;
                }
            } else if bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_' {
                let start = i + 1;
                let mut end = start + 1;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                let key = &stmt[start..end];
                if let Some(val) = vars.get(key) {
                    out.push_str(val);
                    i = end;
                    continue;
                }
            }
        }

        let ch = stmt[i..].chars().next().expect("valid UTF-8 slice");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

/// Ensures `uuidv7()` exists on servers older than PostgreSQL 18.
async fn ensure_uuidv7(session: &Session) {
    let version_num: i32 = session
        .client()
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .unwrap_or_else(|err| panic!("read server_version_num: {}", describe(&err)))
        .get(0);
    if version_num < 180_000 {
        session
            .run_script("uuidv7 compatibility polyfill", UUIDV7_COMPAT_POLYFILL_SQL)
            .await;
    }
}

/// Creates a fresh database, installs the baseline schema according to `mode`,
/// and returns `(database, session)` ready to execute a suite.
async fn prepare_v57_database(mode: SetupMode) -> (TestDatabase, Session) {
    prepare_v57_database_on(TestDatabase::create_empty().await, mode).await
}

/// [`prepare_v57_database`] on the empty `database` that the caller made.
async fn prepare_v57_database_on(
    database: TestDatabase,
    mode: SetupMode,
) -> (TestDatabase, Session) {
    let session = Session::open(database.url()).await;
    session
        .run_script("set statement_timeout", "SET statement_timeout = '60s';")
        .await;
    ensure_uuidv7(&session).await;

    session
        .run_script(
            "the schema horsies",
            &format!("CREATE SCHEMA {HORSIES_SCHEMA};"),
        )
        .await;
    session
        .run_script("core/baseline/0001_schema.sql", SCHEMA_SQL)
        .await;
    let apply_compact = match mode {
        SetupMode::Bare { apply_compact } => apply_compact,
        SetupMode::Setup | SetupMode::Full => true,
    };
    if apply_compact {
        session
            .run_script("core/baseline/0002_compact_checks.sql", COMPACT_CHECKS_SQL)
            .await;
        session
            .run_script("core/baseline/0002_row_rules.sql", ROW_RULES_SQL)
            .await;
    }

    match mode {
        SetupMode::Bare { .. } => {}
        SetupMode::Setup => {
            let mut runner = ScriptRunner::new(&session, &[("leaf_days", "3"), ("steps_ff", "63")]);
            runner.run_named("v57_setup.sql", V57_SETUP_SQL).await;
        }
        SetupMode::Full => {
            let mut runner = ScriptRunner::new(&session, &[("leaf_days", "3"), ("steps_ff", "63")]);
            runner.run_named("v57_setup.sql", V57_SETUP_SQL).await;
            runner.run_named("v57_compat.sql", V57_COMPAT_SQL).await;
        }
    }

    (database, session)
}

/// Runs `ddl_check_v57.sql` and verifies all DDL cases and 122 width cases pass.
async fn assert_ddl_suite(apply_compact: bool) {
    let (_db, session) = prepare_v57_database(SetupMode::Bare { apply_compact }).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner.run_named("ddl_check_v57.sql", DDL_CHECK_SQL).await;
    let output = runner.finish();

    let failures: Vec<&String> = output
        .first_col_rows
        .iter()
        .filter(|row| row.starts_with("DDLFAIL "))
        .collect();
    assert!(
        failures.is_empty(),
        "DDL check failures (compact={apply_compact}): {failures:#?}"
    );

    let ddlsum = output
        .first_col_rows
        .iter()
        .find(|row| row.starts_with("DDLSUM "))
        .expect("DDLSUM summary row must be present");
    let expected_prefix =
        format!("DDLSUM cases={EXPECTED_DDL_CASES} pass={EXPECTED_DDL_CASES} fail=0 ");
    assert!(
        ddlsum.starts_with(&expected_prefix),
        "unexpected DDLSUM (compact={apply_compact}): {ddlsum}"
    );

    let width_summary = output
        .first_col_rows
        .iter()
        .find(|row| row.starts_with("DDLWIDTH cases_ok="))
        .expect("DDLWIDTH cases_ok summary row must be present");
    assert_eq!(
        width_summary,
        &format!("DDLWIDTH cases_ok={EXPECTED_DDL_WIDTH_CASES}/{EXPECTED_DDL_WIDTH_CASES}")
    );

    let width_rows = output
        .first_col_rows
        .iter()
        .filter(|row| row.starts_with("DDLWIDTH ") && row.ends_with(" bytes"))
        .count();
    assert_eq!(width_rows, EXPECTED_DDL_WIDTH_ROWS);
}

#[tokio::test]
async fn v57_ddl_checks_readable() {
    assert_ddl_suite(false).await;
}

#[tokio::test]
async fn v57_ddl_checks_compact() {
    assert_ddl_suite(true).await;
}

#[tokio::test]
async fn v57_compact_checks_equivalence_proof() {
    let database = TestDatabase::create_empty().await;
    let session = Session::open(database.url()).await;
    session
        .run_script("set statement_timeout", "SET statement_timeout = '60s';")
        .await;

    session
        .run_script(
            "create rd and cp schemas",
            "CREATE SCHEMA rd; CREATE SCHEMA cp;",
        )
        .await;
    // The functions bind their search path to the schema horsies, which
    // these two schemas are not: their bodies are not checked at creation.
    session
        .run_script(
            "check_function_bodies=off",
            "SET check_function_bodies = off;",
        )
        .await;
    session
        .run_script("search_path=rd", "SET search_path = rd;")
        .await;
    session.run_script("rd 0001_schema.sql", SCHEMA_SQL).await;

    session
        .run_script("search_path=cp", "SET search_path = cp;")
        .await;
    session.run_script("cp 0001_schema.sql", SCHEMA_SQL).await;
    session
        .run_script("cp 0002_compact_checks.sql", COMPACT_CHECKS_SQL)
        .await;

    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("compact_checks_proof.sql", COMPACT_CHECKS_PROOF_SQL)
        .await;
    let output = runner.finish();

    let names_line = output
        .first_col_rows
        .iter()
        .find(|r| r.starts_with("NAMES "))
        .expect("NAMES line missing from compact_checks_proof.sql");
    assert_eq!(
        names_line,
        &format!(
            "NAMES rd={EXPECTED_TOTAL_CHECKS} cp={EXPECTED_TOTAL_CHECKS} \
             paired={EXPECTED_TOTAL_CHECKS} changed={EXPECTED_COMPACT_CHANGED_CHECKS} \
             unchanged={EXPECTED_COMPACT_UNCHANGED_CHECKS}"
        )
    );

    let text_line = output
        .first_col_rows
        .iter()
        .find(|r| r.starts_with("TEXT "))
        .expect("TEXT line missing from compact_checks_proof.sql");
    assert_eq!(
        text_line,
        &format!(
            "TEXT changed={EXPECTED_COMPACT_CHANGED_CHECKS} \
             equal_after_normalize={EXPECTED_COMPACT_CHANGED_CHECKS} different=0"
        )
    );

    let text_diffs: Vec<&String> = output
        .first_col_rows
        .iter()
        .filter(|r| r.starts_with("TEXTDIFF "))
        .collect();
    assert!(text_diffs.is_empty(), "compact TEXTDIFF: {text_diffs:#?}");

    let row_mismatches: Vec<&String> = output
        .first_col_rows
        .iter()
        .filter(|r| {
            (r.starts_with("ROWS ") || r.starts_with("SAMPLE ")) && !r.ends_with("mismatches=0")
        })
        .collect();
    assert!(
        row_mismatches.is_empty(),
        "compact CHECK equivalence mismatches: {row_mismatches:#?}"
    );
}

/// The lines of `output` that begin with `prefix`.
fn proof_lines<'a>(output: &'a ScriptOutput, prefix: &str) -> Vec<&'a String> {
    output
        .first_col_rows
        .iter()
        .filter(|row| row.starts_with(prefix))
        .collect()
}

/// Asserts that `output` has `expected` lines that begin with `prefix`, and
/// that each of them ends with `suffix`.
fn assert_proof_lines(output: &ScriptOutput, prefix: &str, expected: usize, suffix: &str) {
    let lines = proof_lines(output, prefix);
    assert_eq!(lines.len(), expected, "the {prefix}lines: {lines:#?}");
    let other: Vec<&&String> = lines
        .iter()
        .filter(|line| !line.ends_with(suffix))
        .collect();
    assert!(
        other.is_empty(),
        "{prefix}lines that do not end with `{suffix}`: {other:#?}"
    );
}

/// A database with the schema `rd` (the readable schema) and the schema `rr`
/// (the schema, then the compact CHECKs, then the row rules), and a session
/// on it.
async fn prepare_row_rules_proof_database() -> (TestDatabase, Session) {
    let database = TestDatabase::create_empty().await;
    let session = Session::open(database.url()).await;
    // One statement compares the verdicts of every generated row of all rules.
    session
        .run_script("set statement_timeout", "SET statement_timeout = '180s';")
        .await;
    // The functions bind their search path to the schema horsies, which
    // these two schemas are not: their bodies are not checked at creation.
    session
        .run_script(
            "create rd and rr schemas",
            "CREATE SCHEMA rd; CREATE SCHEMA rr; SET check_function_bodies = off;",
        )
        .await;
    session
        .run_script("search_path=rd", "SET search_path = rd;")
        .await;
    session.run_script("rd 0001_schema.sql", SCHEMA_SQL).await;
    session
        .run_script("search_path=rr", "SET search_path = rr;")
        .await;
    session.run_script("rr 0001_schema.sql", SCHEMA_SQL).await;
    session
        .run_script("rr 0002_compact_checks.sql", COMPACT_CHECKS_SQL)
        .await;
    session
        .run_script("rr 0002_row_rules.sql", ROW_RULES_SQL)
        .await;
    (database, session)
}

/// Each row rule function of `0002_row_rules.sql` holds the readable CHECKs
/// of its table: the same expressions in the order of PostgreSQL, the same
/// verdict for each generated row, and for every rule a real write that both
/// forms refuse with SQLSTATE 23514 and the name of the rule
/// (`row_rules_proof.sql` states the method).
#[tokio::test]
async fn v57_row_rules_equivalence_proof() {
    let (_database, session) = prepare_row_rules_proof_database().await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("row_rules_proof.sql", ROW_RULES_PROOF_SQL)
        .await;
    let output = runner.finish();

    let tables = EXPECTED_ROW_RULE_TABLES;
    let rules = EXPECTED_ROW_RULES;
    assert_eq!(
        proof_lines(&output, "RULETABLES "),
        [&format!(
            "RULETABLES tables={tables} functions={tables} rules={rules}"
        )]
    );
    assert_proof_lines(
        &output,
        "RULENAMES ",
        tables,
        " missing_in_function=0 unknown_in_function=0 checks_of_the_table=1",
    );
    assert_proof_lines(
        &output,
        "RULECALL ",
        tables,
        " call_in_argument_order=true argument_types_differ=0",
    );
    assert_proof_lines(
        &output,
        "RULETEXT ",
        tables,
        " text_differs=0 in_byte_order=true first_test_is_these_rules=true",
    );
    assert_proof_lines(&output, "RULEROWS ", rules, " mismatches=0");
    assert_proof_lines(&output, "RULESAMPLE ", tables, " mismatches=0");
    assert_proof_lines(
        &output,
        "RULENULLS ",
        tables,
        " readable=PASS row_rules=PASS",
    );
    let witnesses = proof_lines(&output, "RULEWITNESS ").len();
    assert_proof_lines(
        &output,
        "RULEWITNESS ",
        witnesses,
        " refused_alike_under_the_rule_name=true",
    );
    let refused = proof_lines(&output, "RULEREFUSED ");
    assert!(
        matches!(
            refused.as_slice(),
            [line] if line.starts_with(&format!("RULEREFUSED rules={rules} "))
                && line.ends_with(" not_refused=0")
        ),
        "every rule needs a write that both forms refuse under its name: {refused:#?}, {:#?}",
        proof_lines(&output, "RULENOTREFUSED ")
    );
}

/// The counts of the catalog objects of the schema `horsies` that the
/// baseline files create (the foreign keys are the constraints of the schema
/// itself, not the copies that a partition attach makes).
#[derive(Debug, PartialEq, Eq)]
struct ObjectCounts {
    foreign_keys: i64,
    tables: i64,
    indexes: i64,
    relations: i64,
}

async fn count_baseline_objects(session: &Session) -> ObjectCounts {
    let row = session
        .client()
        .query_one(
            "SELECT \
                 (SELECT count(*) FROM pg_constraint c \
                    JOIN pg_namespace n ON n.oid = c.connamespace \
                    WHERE n.nspname = $1 AND c.contype = 'f' AND c.conparentid = 0), \
                 (SELECT count(*) FROM pg_class c \
                    JOIN pg_namespace n ON n.oid = c.relnamespace \
                    WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')), \
                 (SELECT count(*) FROM pg_class c \
                    JOIN pg_namespace n ON n.oid = c.relnamespace \
                    WHERE n.nspname = $1 AND c.relkind IN ('i', 'I')), \
                 (SELECT count(*) FROM pg_class c \
                    JOIN pg_namespace n ON n.oid = c.relnamespace \
                    WHERE n.nspname = $1)",
            &[&HORSIES_SCHEMA],
        )
        .await
        .unwrap_or_else(|err| panic!("count the objects of the baseline: {}", describe(&err)));
    ObjectCounts {
        foreign_keys: row.get(0),
        tables: row.get(1),
        indexes: row.get(2),
        relations: row.get(3),
    }
}

#[tokio::test]
async fn v57_baseline_object_counts() {
    let (_db, session) = prepare_v57_database(SetupMode::Bare {
        apply_compact: true,
    })
    .await;
    assert_eq!(
        count_baseline_objects(&session).await,
        ObjectCounts {
            foreign_keys: EXPECTED_FOREIGN_KEYS,
            tables: EXPECTED_TABLES,
            indexes: EXPECTED_INDEXES,
            relations: EXPECTED_RELATIONS,
        }
    );
}

#[tokio::test]
async fn v57_correctness_suite() {
    let (_db, session) = prepare_v57_database(SetupMode::Full).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("correctness_v57.sql", CORRECTNESS_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_CORRECTNESS_CHECKS);
}

/// The correctness suite under a default collation that ignores punctuation
/// at the first level, as glibc's `en_US.UTF-8` does: every check that the
/// suite holds under the code point order holds under it too, so no function
/// of the baseline orders text by the collation of the database.
#[tokio::test]
async fn v57_correctness_suite_under_a_collation_that_ignores_punctuation() {
    let database = TestDatabase::create_empty_ignoring_punctuation().await;
    let (_db, session) = prepare_v57_database_on(database, SetupMode::Full).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("correctness_v57.sql", CORRECTNESS_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_CORRECTNESS_CHECKS);
}

#[tokio::test]
async fn v57_generic_plans() {
    let (_db, session) = prepare_v57_database(SetupMode::Full).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner.run_named("plans_v57.sql", PLANS_SQL).await;
    let output = runner.finish();

    let failed_plans: Vec<&String> = output
        .first_col_rows
        .iter()
        .filter(|r| r.starts_with("PLAN FAIL "))
        .collect();
    assert!(failed_plans.is_empty(), "plan failures: {failed_plans:#?}");

    let summary = output
        .first_col_rows
        .iter()
        .find(|r| r.starts_with("PLANSUM "))
        .expect("PLANSUM row missing");
    assert_eq!(
        summary,
        &format!(
            "PLANSUM plans={EXPECTED_PLAN_COUNT} ok={EXPECTED_PLAN_COUNT} \
             fail=0 removed={EXPECTED_PLAN_REMOVED}"
        )
    );
}

#[tokio::test]
async fn v57_clock_plan_equivalence() {
    let (_db, session) = prepare_v57_database(SetupMode::Full).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("plans_equiv_v57.sql", PLANS_EQUIV_SQL)
        .await;
    let output = runner.finish();

    let diffs: Vec<&String> = output
        .first_col_rows
        .iter()
        .filter(|r| r.starts_with("PLANEQUIV DIFF "))
        .collect();
    assert!(diffs.is_empty(), "clock plan diffs: {diffs:#?}");

    let summary = output
        .first_col_rows
        .iter()
        .find(|r| r.starts_with("PLANEQUIVSUM "))
        .expect("PLANEQUIVSUM row missing");
    assert_eq!(
        summary,
        &format!(
            "PLANEQUIVSUM statements={EXPECTED_PLAN_COUNT} equal={EXPECTED_PLAN_COUNT} \
             differ=0 plans_that_name_a_clock_function=0 \
             plans_that_read_the_clock={EXPECTED_CLOCK_READS}"
        )
    );

    let testclock_rows: Vec<&String> = output
        .first_col_rows
        .iter()
        .filter(|r| r.starts_with("TESTCLOCK "))
        .collect();
    assert_eq!(
        testclock_rows.len(),
        5,
        "expected 5 TESTCLOCK rows: {testclock_rows:#?}"
    );
    for row in &testclock_rows[..4] {
        assert!(
            !row.ends_with("index_cond=NONE"),
            "test clock query lost index condition: {row}"
        );
    }
    assert!(
        testclock_rows[4].ends_with("02:00:00"),
        "expected 2-hour test clock advance: {}",
        testclock_rows[4]
    );
}

#[tokio::test]
async fn v57_amendments_core() {
    let (_db, session) = prepare_v57_database(SetupMode::Setup).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("amendments_v57.sql", AMENDMENTS_V57_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_AMENDMENTS_V57_CHECKS);
}

#[tokio::test]
async fn v57_amendments_carried_53() {
    let (_db, session) = prepare_v57_database(SetupMode::Setup).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("amendments_v53_on_v57.sql", AMENDMENTS_V53_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_AMENDMENTS_V53_CHECKS);
}

#[tokio::test]
async fn v57_amendments_carried_54() {
    let (_db, session) = prepare_v57_database(SetupMode::Setup).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("amendments_v54_on_v57.sql", AMENDMENTS_V54_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_AMENDMENTS_V54_CHECKS);
}

#[tokio::test]
async fn v57_amendments_carried_55() {
    let (_db, session) = prepare_v57_database(SetupMode::Setup).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("amendments_v55_on_v57.sql", AMENDMENTS_V55_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_AMENDMENTS_V55_CHECKS);
}

#[tokio::test]
async fn v57_amendments_carried_56() {
    let (_db, session) = prepare_v57_database(SetupMode::Setup).await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("amendments_v56_on_v57.sql", AMENDMENTS_V56_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_AMENDMENTS_V56_CHECKS);
}

#[tokio::test]
async fn v57_alternatives_suite() {
    let (_db, session) = prepare_v57_database(SetupMode::Bare {
        apply_compact: false,
    })
    .await;
    let mut runner = ScriptRunner::new(&session, &[]);
    runner
        .run_named("alternatives_v57.sql", ALTERNATIVES_SQL)
        .await;
    let output = runner.finish();
    assert_eq!(output.check_ok_count(), EXPECTED_ALTERNATIVES_CHECKS);
}

#[test]
fn expand_vars_preserves_casts_assignments_and_quotes() {
    let mut vars = HashMap::new();
    vars.insert("id".to_owned(), "a'b".to_owned());
    vars.insert("gen".to_owned(), "42".to_owned());

    let sql = "SELECT :'id'::text, :gen::bigint, 'literal :gen', $q$:gen$q$ -- :id\n;";
    let expanded = expand_vars("unit", 1, sql, &vars);
    assert_eq!(
        expanded,
        "SELECT 'a''b'::text, 42::bigint, 'literal :gen', $q$:gen$q$ -- :id\n;"
    );
}

#[test]
fn parse_dollar_tag_handles_empty_and_named_tags() {
    assert_eq!(parse_dollar_tag("$$body$$").as_deref(), Some("$$"));
    assert_eq!(parse_dollar_tag("$q$body$q$").as_deref(), Some("$q$"));
    assert_eq!(parse_dollar_tag("$1 + $2"), None);
    assert_eq!(parse_dollar_tag("$bad-tag$"), None);
}
