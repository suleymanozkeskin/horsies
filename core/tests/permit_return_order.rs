//! Structural guards over the return of the permits of a claim.
//!
//! A return of a permit locks a row of `perennial_queue_permit_stripes`, and the
//! lock stays up to the end of the transaction. Many writers lock a queue entry
//! first and a stripe after it. A writer that holds a stripe while it waits for
//! such an entry can wait for a writer that waits for its stripe. So a function
//! of the baseline:
//!
//! 1. takes every lock that it waits for before it returns a permit, and
//! 2. returns its permits in one call, not in a loop: one call locks its stripes
//!    in ascending order, and two calls do not.
//!
//! The scan of this order reads the text of each function in
//! `core/baseline/*.sql`. It follows a return to the `RETURN` that ends its
//! branch, by the indentation of the lines. The lines of an `ELSE` after a return
//! count as lines after it. The functions that return a permit are computed from
//! the text: `perennial_return_permits_now`, and each function that calls one of
//! them.
//!
//! The scan does not follow a transaction of several statements. Such a
//! transaction of the core owes its returns up to its commit command
//! (`begin_owing_permit_returns` in `core/src/db/transaction.rs`). The other
//! guards keep that true:
//!
//! - the list of the functions that need this begin is the computed set. The
//!   tests of the core refuse a statement that calls one of them in a transaction
//!   with the plain begin;
//! - the setting and the list of the owed returns have one reader and one writer
//!   in the baseline, and one production source file of the core holds the text that
//!   sets the setting. The begin sends it, and a database step sends it again after the SQL
//!   of the user, in the transaction of such a begin.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use perennial_core::BASELINE_SQL_FILE_TEXTS;
use proc_macro2::{TokenStream, TokenTree};

use crate::production_sources::{production_sources, without_test_items};

/// The one function that writes the stripes of a returned permit.
const RETURN_NOW: &str = "perennial_return_permits_now";

/// The functions that call [`RETURN_NOW`]: the entry of every return, and the
/// return of what a transaction owes.
const CALLERS_OF_RETURN_NOW: [&str; 2] =
    ["perennial_return_owed_permits", "perennial_return_permits"];

/// The begin of the names of the two settings: the one that makes the returns of
/// a transaction owed, and the list of them.
const SETTINGS: &str = "perennial.permit_returns";

/// The one production source file of the core that names a setting, and that holds the list
/// of the functions that can return a permit.
const TRANSACTION_SOURCE: &str = "db/transaction.rs";

/// The parts of a statement that can wait for a lock. A notice row
/// (`perennial_owe_notice`, `perennial_owe_permit_notice`) and
/// `perennial_commit_waits_for_replication` wait for none.
const WAITS: [&str; 11] = [
    "insert into",
    "update ",
    "delete from",
    "for update",
    "for no key update",
    "for share",
    "for key share",
    "pg_advisory_xact_lock",
    "perennial_arm_wake_up(",
    "perennial_next_wake_up_route(",
    "perennial_run_limit_",
];

/// The first line of the statement that writes the change notices of a run.
const CHANGE_NOTICES: &str = "insert into perennial_run_change_notices (";

/// The first line of the delete of the wake-up in the `ELSE` branch beside a
/// branch that returned the permits. The two branches never run together: the
/// scan counts the lines of an `ELSE` as lines after the return.
const DELETE_IN_THE_OTHER_BRANCH: &str = "delete from perennial_wake_up_queue";

/// A function whose text has a wait after a return of a permit.
struct KnownException {
    function: &'static str,
    /// Every line that the scan finds, in the order of the text.
    waits_after_a_return: &'static [&'static str],
    /// Why the function keeps them.
    reason: &'static str,
}

/// The functions that the scan finds, each with the exact lines. The core sends
/// the last three only in a transaction that owes its returns: their return
/// locks nothing before the commit command, so no lock comes after it. The scan
/// reads the text only, so they stay in this list.
const KNOWN_EXCEPTIONS: [KnownException; 4] = [
    KnownException {
        function: "perennial_begin_wake_up",
        waits_after_a_return: &[
            DELETE_IN_THE_OTHER_BRANCH,
            DELETE_IN_THE_OTHER_BRANCH,
            CHANGE_NOTICES,
        ],
        reason: "the core sends it in autocommit first, and it returns at once there. The \
                 quarantine at the crash limit then writes the change notices of the run, whose \
                 row the function has locked. When the function answers that it needs a \
                 transaction, it wrote nothing, and the core sends it again in a transaction \
                 that owes its returns: the return is owed up to the commit command there",
    },
    KnownException {
        function: "perennial_end_workflow_run",
        waits_after_a_return: &[
            "update perennial_idempotency_keys k",
            "perform perennial_run_limit_remove_waiter_locked(",
            "perform perennial_run_limit_move_place_locked(",
            "insert into perennial_workflow_run_inbox (",
            "perform perennial_arm_wake_up(",
            CHANGE_NOTICES,
        ],
        reason: "the return is owed up to the commit command",
    },
    KnownException {
        function: "perennial_quarantine_workflow_run",
        waits_after_a_return: &[DELETE_IN_THE_OTHER_BRANCH, CHANGE_NOTICES],
        reason: "the return is owed up to the commit command",
    },
    KnownException {
        function: "perennial_release_wake_up",
        waits_after_a_return: &[DELETE_IN_THE_OTHER_BRANCH, CHANGE_NOTICES],
        reason: "the return is owed up to the commit command",
    },
];

/// One place where a function breaks the rule, with the line of its text.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OrderBreak {
    WaitAfterReturn(String),
    ReturnInLoop(String),
}

/// The line `raw` with no comment, no indentation and no schema name, in lower
/// case.
fn plain(raw: &str) -> String {
    raw.find("--")
        .map_or(raw, |at| &raw[..at])
        .trim()
        .to_ascii_lowercase()
        .replace("perennial.perennial_", "perennial_")
}

/// Whether `line` calls one of `functions`.
fn calls_one_of(line: &str, functions: &BTreeSet<&str>) -> bool {
    functions
        .iter()
        .any(|name| line.contains(&format!("{name}(")))
}

fn can_wait(line: &str) -> bool {
    WAITS.iter().any(|part| line.contains(part))
}

/// Whether the statement of `line` leaves the function. `RETURN QUERY` and
/// `RETURN NEXT` add rows and go on.
fn leaves_the_function(line: &str) -> bool {
    let mut words = line.split_whitespace();
    let is_return = words
        .next()
        .is_some_and(|word| word.trim_end_matches(';') == "return");
    is_return && !matches!(words.next(), Some("query" | "next"))
}

/// The places where the function with the text `sql` breaks the rule, when
/// `returning` are the functions that return a permit. The first line names the
/// function and is not read.
///
/// `since_return` is the least indentation of the lines after a return of a
/// permit. A `RETURN` that is not deeper ends every path from that return.
fn order_breaks(sql: &str, returning: &BTreeSet<&str>) -> Vec<OrderBreak> {
    let mut found = Vec::new();
    let mut open_loops = 0_usize;
    let mut since_return: Option<usize> = None;
    for raw in sql.lines().skip(1) {
        let line = plain(raw);
        if line.is_empty() {
            continue;
        }
        let indentation = raw.len() - raw.trim_start().len();
        if since_return.is_some() && can_wait(&line) {
            found.push(OrderBreak::WaitAfterReturn(line.clone()));
        }
        if calls_one_of(&line, returning) {
            if open_loops > 0 {
                found.push(OrderBreak::ReturnInLoop(line.clone()));
            }
            since_return = Some(since_return.unwrap_or(indentation));
        }
        since_return = since_return
            .map(|least| least.min(indentation))
            .filter(|least| !(leaves_the_function(&line) && indentation <= *least));
        if line.starts_with("end loop") {
            open_loops = open_loops.saturating_sub(1);
        } else if line == "loop" || line.ends_with(" loop") {
            open_loops += 1;
        }
    }
    found
}

/// The name and the text of each `CREATE FUNCTION` of the baseline.
fn baseline_functions() -> Vec<(String, String)> {
    let mut found = Vec::new();
    for (_, sql) in BASELINE_SQL_FILE_TEXTS {
        for text in sql.split("\nCREATE FUNCTION ").skip(1) {
            let name_end = text.find('(').expect("a function has an argument list");
            found.push((text[..name_end].trim().to_owned(), text.to_owned()));
        }
    }
    found
}

/// The names of `functions` whose text, with no comment, has a line that `holds`.
fn functions_with_a_line(
    functions: &[(String, String)],
    holds: impl Fn(&str) -> bool,
) -> BTreeSet<&str> {
    functions
        .iter()
        .filter(|(_, sql)| sql.lines().skip(1).any(|line| holds(&plain(line))))
        .map(|(name, _)| name.as_str())
        .collect()
}

/// The functions of `functions` that can return a permit: [`RETURN_NOW`], and
/// each one that calls one of them. Each round adds a function or is the last,
/// so the count of the functions bounds the rounds.
fn permit_returning(functions: &[(String, String)]) -> BTreeSet<&str> {
    let mut returning = BTreeSet::from([RETURN_NOW]);
    for _round in functions {
        let callers = functions_with_a_line(functions, |line| calls_one_of(line, &returning));
        let known = returning.len();
        returning.extend(callers);
        if returning.len() == known {
            break;
        }
    }
    returning
}

#[test]
fn a_function_returns_its_permits_as_its_last_lock() {
    let functions = baseline_functions();
    let returning = permit_returning(&functions);
    for writer in [
        "perennial_end_task_run",
        "perennial_end_task_run_batch",
        "perennial_lease_expiry_pass",
        "perennial_release_attempt_to_isolated_route",
        "perennial_wake_up_claim_expiry_pass",
    ] {
        assert!(
            returning.contains(writer),
            "the scan finds no permit return in {writer}: {returning:?}"
        );
    }

    let breaks: BTreeMap<&str, Vec<OrderBreak>> = functions
        .iter()
        .map(|(name, sql)| (name.as_str(), order_breaks(sql, &returning)))
        .filter(|(_, found)| !found.is_empty())
        .collect();
    let known: BTreeMap<&str, Vec<OrderBreak>> = KNOWN_EXCEPTIONS
        .iter()
        .map(|exception| {
            let lines = exception.waits_after_a_return.iter();
            let waits = lines.map(|line| OrderBreak::WaitAfterReturn((*line).to_owned()));
            (exception.function, waits.collect())
        })
        .collect();
    let reasons: Vec<(&str, &str)> = KNOWN_EXCEPTIONS
        .iter()
        .map(|exception| (exception.function, exception.reason))
        .collect();
    assert_eq!(
        breaks, known,
        "a function that breaks the order returns its permits after its other locks, and a line \
         that keeps the order is no exception. The exceptions: {reasons:#?}"
    );
}

/// The source folder of the core.
fn source_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

/// The names in the list `PERMIT_RETURNING_FUNCTIONS` of [`TRANSACTION_SOURCE`].
fn listed_in_the_core() -> BTreeSet<String> {
    let path = source_root().join(TRANSACTION_SOURCE);
    let source = fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    let (_, after) = source
        .split_once("const PERMIT_RETURNING_FUNCTIONS: ")
        .expect("the list of the core");
    let (_, entries) = after.split_once("= [").expect("the begin of the list");
    let (entries, _) = entries.split_once("];").expect("the end of the list");
    entries
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

#[test]
fn the_core_lists_every_function_that_can_return_a_permit() {
    let functions = baseline_functions();
    let computed: BTreeSet<String> = permit_returning(&functions)
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        listed_in_the_core(),
        computed,
        "PERMIT_RETURNING_FUNCTIONS in core/src/{TRANSACTION_SOURCE} (left) names each baseline \
         function that can return a permit (right)"
    );
}

/// Whether a text literal of `tokens` names a setting of the owed returns.
fn names_a_setting(tokens: TokenStream) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Group(group) => names_a_setting(group.stream()),
        TokenTree::Literal(literal) => literal.to_string().contains(SETTINGS),
        TokenTree::Ident(_) | TokenTree::Punct(_) => false,
    })
}

/// A permit is lost when a transaction owes its returns and nothing returns them
/// at its commit. Only the file of the transaction that has such a commit names
/// the setting.
#[test]
fn only_the_transaction_of_the_core_makes_a_return_owed() {
    let naming: BTreeSet<String> = production_sources(&source_root())
        .into_iter()
        .filter(|source| names_a_setting(source.tokens.clone()))
        .map(|source| source.relative)
        .collect();
    assert_eq!(
        naming,
        BTreeSet::from([TRANSACTION_SOURCE.to_owned()]),
        "the source files that name a setting of the owed returns"
    );

    let functions = baseline_functions();
    let entries = BTreeSet::from(CALLERS_OF_RETURN_NOW);
    assert_eq!(
        functions_with_a_line(&functions, |line| line.contains(SETTINGS)),
        entries,
        "the baseline functions that name a setting of the owed returns"
    );
    let now = BTreeSet::from([RETURN_NOW]);
    assert_eq!(
        functions_with_a_line(&functions, |line| calls_one_of(line, &now)),
        entries,
        "every other function returns through perennial_return_permits, so its return can be owed"
    );
}

/// The scan reads production code only: an item under `#[cfg(test)]` can name a setting, and
/// the file of such a module is not read.
#[test]
fn a_test_item_that_names_a_setting_is_not_found() {
    let named = r#"fn begin() { send("SET LOCAL perennial.permit_returns = 'owed'"); }"#;
    let read = |source: &str| {
        let tokens = TokenStream::from_str(source).expect("lex");
        without_test_items(tokens, Path::new("src/db/mod.rs"))
    };
    assert!(names_a_setting(read(named).tokens));
    let in_test_items = [
        format!("#[cfg(test)] mod tests {{ {named} }}"),
        format!("#[cfg(test)] #[tokio::test] {named}"),
        format!("mod reads {{ #[cfg(all(test, unix))] {named} }}"),
    ];
    for source in in_test_items {
        assert!(!names_a_setting(read(&source).tokens), "{source}");
    }
    let modules = read("#[cfg(test)] mod step_tests; mod step;").module_files;
    assert_eq!(modules, [Path::new("src/db/step/mod.rs")]);
}

/// The functions that the examples below call.
fn returning_in_the_examples() -> BTreeSet<&'static str> {
    BTreeSet::from([
        "perennial_release_attempt",
        "perennial_return_permits_of_entries",
        "perennial_return_wake_up_permits",
    ])
}

/// The end of a function, with the entry of another run after the return.
const WAIT_AFTER_THE_RETURN: &str = "perennial_example() RETURNS void
AS $perennial$
BEGIN
    IF v_has_permits THEN
        PERFORM perennial_return_permits_of_entries(v_routes, v_queue_stripes, v_cluster_stripes);
    END IF;
    PERFORM perennial.perennial_arm_wake_up(v_run);
END;
$perennial$;";

/// A pass that returns the permits of each entry by itself.
const RETURN_IN_A_LOOP: &str = "perennial_example() RETURNS void
AS $perennial$
BEGIN
    FOR v_rec IN
        SELECT 1
    LOOP
        PERFORM perennial_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);
    END LOOP;
END;
$perennial$;";

/// A `RETURN` under a condition does not end the path from the return of the
/// permit.
const WAIT_AFTER_A_CONDITION: &str = "perennial_example() RETURNS text
AS $perennial$
BEGIN
    v_outcome := perennial_release_attempt(p_task_run_id, p_worker_id, p_generation);
    IF v_outcome <> 'RELEASED' THEN
        RETURN v_outcome;
    END IF;
    INSERT INTO perennial_route_priorities (route_id, priority)
    VALUES (v_route_id, v_priority);
    RETURN 'RELEASED';
END;
$perennial$;";

/// Two branches that each return the permits last, and a comment with the text
/// of a wait.
const RETURN_LAST: &str = "perennial_example() RETURNS text
AS $perennial$
BEGIN
    IF v_ended THEN
        DELETE FROM perennial_wake_up_queue WHERE workflow_run_id = v_run;
        PERFORM perennial_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);
        RETURN QUERY SELECT 1;
        RETURN;
    END IF;
    UPDATE perennial_wake_up_queue SET state = 1 WHERE workflow_run_id = v_run;
    PERFORM perennial_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);
    -- No UPDATE of an entry comes here.
    PERFORM perennial_owe_notice('perennial_route_1', 'x');
    RETURN 'RELEASED';
END;
$perennial$;";

#[test]
fn the_scan_finds_a_wait_after_a_return_and_a_return_in_a_loop() {
    let returning = returning_in_the_examples();
    assert_eq!(
        order_breaks(WAIT_AFTER_THE_RETURN, &returning),
        [OrderBreak::WaitAfterReturn(
            "perform perennial_arm_wake_up(v_run);".to_owned()
        )]
    );
    assert_eq!(
        order_breaks(RETURN_IN_A_LOOP, &returning),
        [OrderBreak::ReturnInLoop(
            "perform perennial_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);"
                .to_owned()
        )]
    );
    assert_eq!(
        order_breaks(WAIT_AFTER_A_CONDITION, &returning),
        [OrderBreak::WaitAfterReturn(
            "insert into perennial_route_priorities (route_id, priority)".to_owned()
        )]
    );
    let kept = order_breaks(RETURN_LAST, &returning);
    assert!(kept.is_empty(), "{kept:?}");
}

/// A function that calls a returning function through another one returns a
/// permit too, and a comment is no call.
#[test]
fn the_scan_follows_the_calls_inside_the_baseline() {
    let function = |name: &str, body: &str| (name.to_owned(), format!("{name}()\n{body}"));
    let functions = [
        function("perennial_outer", "    PERFORM perennial_inner(1);"),
        function(
            "perennial_inner",
            "    PERFORM perennial_return_permits_now(1);",
        ),
        function(RETURN_NOW, "    UPDATE perennial_queue_permit_stripes"),
        function(
            "perennial_other",
            "    -- perennial_return_permits_now(1) is not called.",
        ),
    ];
    assert_eq!(
        permit_returning(&functions),
        BTreeSet::from(["perennial_inner", "perennial_outer", RETURN_NOW])
    );
}
