//! The order in which a statement takes the leaves of a run.
//!
//! The drop of an id range takes the leaves of the range in the order of
//! [`ALL_FACT_TABLES`], and holds each until its transaction ends. A read that takes two of
//! them in another order can hold the leaf that the drop waits for, while it waits for the
//! leaf that the drop holds: PostgreSQL then ends one of the two with `40P01`.
//!
//! The drop waits at the first leaf that somebody holds, and holds only the leaves before
//! it. So the deadlock needs a transaction that asks for a leaf before every leaf that it
//! holds. The rule is wider than that: one order for each statement is easier to keep and
//! to check than the question what the transaction holds.
//!
//! PostgreSQL locks the tables of a statement when it reads the text: those of the `WITH`
//! part first, then those of `FROM`, then those of the select list. So a statement whose
//! joins need another order names its leaves once more, in a `WITH` part that nothing uses
//! ([`leaves_in_drop_order`]). PostgreSQL leaves such a part out of the plan and never runs
//! it. The test `core/tests/leaf_lock_order.rs` reads every statement text for this rule.

use crate::core::history::names::ALL_FACT_TABLES;

/// The `WITH` part that names `leaves`, each with its fact table, in the order of the drop.
/// It stands at the start of a statement that has no `WITH` part of its own. Pure.
///
/// Panics (a defect of the caller): a table that is no fact table.
pub(crate) fn leaves_in_drop_order(leaves: &[(&'static str, &str)]) -> String {
    let mut placed: Vec<(usize, &str)> = leaves
        .iter()
        .map(|(table, leaf)| {
            let place = ALL_FACT_TABLES
                .iter()
                .position(|spec| spec.table_name == *table)
                .unwrap_or_else(|| {
                    panic!("{table} is no fact table, so no drop takes a leaf of it")
                });
            (place, *leaf)
        })
        .collect();
    placed.sort_unstable();
    let named: Vec<String> = placed
        .iter()
        .map(|(_place, leaf)| format!("horsies.{leaf}"))
        .collect();
    format!(
        "WITH leaves_in_drop_order AS (SELECT FROM {}) ",
        named.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_leaves_stand_in_the_order_of_the_drop_whatever_the_order_of_the_call() {
        assert_eq!(
            leaves_in_drop_order(&[
                ("horsies_workflow_run_published_values", "pv"),
                ("horsies_workflow_run_steps", "s"),
                ("horsies_workflow_runs", "r"),
                ("horsies_task_run_ends", "e"),
            ]),
            "WITH leaves_in_drop_order AS (SELECT FROM horsies.e, horsies.r, horsies.s, horsies.pv) "
        );
    }
}
