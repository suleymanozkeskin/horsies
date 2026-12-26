//! Structural guard over the baseline functions that return the permits of a
//! claim.
//!
//! A return of a permit locks a row of `horsies_queue_permit_stripes`, and the
//! lock stays up to the end of the transaction. Many writers lock a queue entry
//! first and a stripe after it. A writer that holds a stripe while it waits for
//! such an entry can wait for a writer that waits for its stripe. So a function:
//!
//! 1. takes every lock that it waits for before it returns a permit, and
//! 2. returns its permits in one call, not in a loop: one call locks its stripes
//!    in ascending order, and two calls do not.
//!
//! The scan reads the text of each function in `core/baseline/*.sql`. It follows
//! a return to the `RETURN` that ends its branch, by the indentation of the
//! lines. The lines of an `ELSE` after a return count as lines after it. The scan
//! does not follow the calls of a caller: a transaction of several functions has
//! the order that its caller gives it.

use std::collections::{BTreeMap, BTreeSet};

use horsies_core::BASELINE_SQL_FILE_TEXTS;

/// The calls that return permits. `horsies_release_attempt` returns the permits
/// of the attempt as its last lock.
const PERMIT_RETURNS: [&str; 5] = [
    "horsies_return_permits(",
    "horsies_return_permits_of_entries(",
    "horsies_return_attempt_permits(",
    "horsies_return_wake_up_permits(",
    "horsies_release_attempt(",
];

/// The parts of a statement that can wait for a lock. A notice row
/// (`horsies_owe_notice`, `horsies_owe_permit_notice`) and
/// `horsies_commit_waits_for_replication` wait for none.
const WAITS: [&str; 11] = [
    "insert into",
    "update ",
    "delete from",
    "for update",
    "for no key update",
    "for share",
    "for key share",
    "pg_advisory_xact_lock",
    "horsies_arm_wake_up(",
    "horsies_next_wake_up_route(",
    "horsies_run_limit_",
];

/// The functions that break the rule, each with the reason that the scan finds.
const KNOWN_EXCEPTIONS: [(&str, &str); 4] = [
    (
        "horsies_begin_wake_up",
        "the quarantine at the crash limit writes the change notices of the run after the return",
    ),
    (
        "horsies_end_workflow_run",
        "the key, the place of the run limit, the inbox and the wake-up of the parent, and the \
         change notices come after the return",
    ),
    (
        "horsies_quarantine_workflow_run",
        "the change notices of the run come after the return",
    ),
    (
        "horsies_release_wake_up",
        "the quarantine at the crash limit writes the change notices of the run after the return",
    ),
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
        .replace("horsies.horsies_", "horsies_")
}

fn returns_a_permit(line: &str) -> bool {
    PERMIT_RETURNS.iter().any(|call| line.contains(call))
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

/// The places where the function with the text `sql` breaks the rule. The first
/// line names the function and is not read.
///
/// `since_return` is the least indentation of the lines after a return of a
/// permit. A `RETURN` that is not deeper ends every path from that return.
fn order_breaks(sql: &str) -> Vec<OrderBreak> {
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
        if returns_a_permit(&line) {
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

#[test]
fn a_function_returns_its_permits_as_its_last_lock() {
    let functions = baseline_functions();
    let returning: BTreeSet<&str> = functions
        .iter()
        .filter(|(_, sql)| {
            sql.lines()
                .skip(1)
                .any(|line| returns_a_permit(&plain(line)))
        })
        .map(|(name, _)| name.as_str())
        .collect();
    for writer in [
        "horsies_end_task_run_batch",
        "horsies_lease_expiry_pass",
        "horsies_release_attempt_to_isolated_route",
        "horsies_wake_up_claim_expiry_pass",
    ] {
        assert!(
            returning.contains(writer),
            "the scan finds no permit return in {writer}: {returning:?}"
        );
    }

    let breaks: BTreeMap<&str, Vec<OrderBreak>> = functions
        .iter()
        .map(|(name, sql)| (name.as_str(), order_breaks(sql)))
        .filter(|(_, found)| !found.is_empty())
        .collect();
    let broken: BTreeSet<&str> = breaks.keys().copied().collect();
    let known: BTreeSet<&str> = KNOWN_EXCEPTIONS.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        broken, known,
        "a function that breaks the order returns its permits after its other locks, and a \
         function that keeps the order is no exception: {breaks:#?}"
    );
}

/// The end of a function, with the entry of another run after the return.
const WAIT_AFTER_THE_RETURN: &str = "horsies_example() RETURNS void
AS $horsies$
BEGIN
    IF v_has_permits THEN
        PERFORM horsies_return_permits_of_entries(v_routes, v_queue_stripes, v_cluster_stripes);
    END IF;
    PERFORM horsies.horsies_arm_wake_up(v_run);
END;
$horsies$;";

/// A pass that returns the permits of each entry by itself.
const RETURN_IN_A_LOOP: &str = "horsies_example() RETURNS void
AS $horsies$
BEGIN
    FOR v_rec IN
        SELECT 1
    LOOP
        PERFORM horsies_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);
    END LOOP;
END;
$horsies$;";

/// A `RETURN` under a condition does not end the path from the return of the
/// permit.
const WAIT_AFTER_A_CONDITION: &str = "horsies_example() RETURNS text
AS $horsies$
BEGIN
    v_outcome := horsies_release_attempt(p_task_run_id, p_worker_id, p_generation);
    IF v_outcome <> 'RELEASED' THEN
        RETURN v_outcome;
    END IF;
    INSERT INTO horsies_route_priorities (route_id, priority)
    VALUES (v_route_id, v_priority);
    RETURN 'RELEASED';
END;
$horsies$;";

/// Two branches that each return the permits last, and a comment with the text
/// of a wait.
const RETURN_LAST: &str = "horsies_example() RETURNS text
AS $horsies$
BEGIN
    IF v_ended THEN
        DELETE FROM horsies_wake_up_queue WHERE workflow_run_id = v_run;
        PERFORM horsies_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);
        RETURN QUERY SELECT 1;
        RETURN;
    END IF;
    UPDATE horsies_wake_up_queue SET state = 1 WHERE workflow_run_id = v_run;
    PERFORM horsies_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);
    -- No UPDATE of an entry comes here.
    PERFORM horsies_owe_notice('horsies_route_1', 'x');
    RETURN 'RELEASED';
END;
$horsies$;";

#[test]
fn the_scan_finds_a_wait_after_a_return_and_a_return_in_a_loop() {
    assert_eq!(
        order_breaks(WAIT_AFTER_THE_RETURN),
        [OrderBreak::WaitAfterReturn(
            "perform horsies_arm_wake_up(v_run);".to_owned()
        )]
    );
    assert_eq!(
        order_breaks(RETURN_IN_A_LOOP),
        [OrderBreak::ReturnInLoop(
            "perform horsies_return_wake_up_permits(v_route, v_queue_stripe, v_cluster_stripe);"
                .to_owned()
        )]
    );
    assert_eq!(
        order_breaks(WAIT_AFTER_A_CONDITION),
        [OrderBreak::WaitAfterReturn(
            "insert into horsies_route_priorities (route_id, priority)".to_owned()
        )]
    );
    let kept = order_breaks(RETURN_LAST);
    assert!(kept.is_empty(), "{kept:?}");
}
