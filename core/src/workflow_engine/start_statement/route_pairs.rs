//! The route priority pairs of the starts that are written in a caller's
//! transaction.
//!
//! A claim reads the pairs of a route, so the pair of a new wake-up exists
//! before the wake-up. A start of the engine writes the pair in its own short
//! transaction. A caller's transaction can stay open for a long time, and every
//! other start that writes the same new pair would wait for its commit. So the
//! pairs are written before the caller's statements, in an autocommit statement
//! on the client's own pool. A pair once written is never deleted.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use crate::broker::core_rows::{checkout_batch, query_in, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{
    BoundStatement, CorePool, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::start::PreparedWorkflowStart;

/// Writes the pairs of the wake-up route of the version `$2` of the workflow
/// `$1`: one pair for each priority in `$3`, and one for the wake-up priority of
/// the version when `$4`. A workflow with no such version writes none.
static ENSURE_START_ROUTE_PAIRS: TypedStatement = TypedStatement::new(
    "workflow_start_in_caller_ensure_route_pairs",
    "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     SELECT r.route_id, p.priority \
     FROM horsies.horsies_workflows w \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = w.workflow_id \
     JOIN horsies.horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.execution_mode = wv.execution_mode \
     CROSS JOIN LATERAL ( \
         SELECT u.priority FROM unnest($3::smallint[]) AS u(priority) \
         UNION \
         SELECT wv.wake_up_priority WHERE $4::boolean \
     ) AS p(priority) \
     WHERE w.name = $1 AND wv.version = $2 \
     ORDER BY r.route_id, p.priority \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int2Array,
        ParameterType::Bool,
    ],
);

/// What the pairs of some starts are made from.
struct WantedPairs {
    workflow_name: String,
    version: i16,
    /// The priorities that the starts give, ascending.
    given: Vec<i16>,
    /// Whether a start takes the wake-up priority of its version.
    of_version: bool,
}

/// The pairs that `items` need. Pure.
///
/// Panics (a defect) when `items` is empty or names two versions: a call starts
/// runs of one version.
fn wanted_pairs(items: &[PreparedWorkflowStart]) -> WantedPairs {
    let (workflow_name, version) = one_version_of(items);
    let given: BTreeSet<i16> = items
        .iter()
        .filter_map(|item| item.priority_override)
        .collect();
    WantedPairs {
        workflow_name: workflow_name.to_owned(),
        version,
        given: given.into_iter().collect(),
        of_version: items.iter().any(|item| item.priority_override.is_none()),
    }
}

/// The workflow name and the version that every one of `items` names. Pure.
///
/// Panics (a defect) when `items` is empty, when an item names no version, or
/// when two items name two versions.
pub(super) fn one_version_of(items: &[PreparedWorkflowStart]) -> (&str, i16) {
    let Some(first) = items.first() else {
        panic!("a start in a caller's transaction has no item");
    };
    let Some(version) = first.version else {
        panic!(
            "the start of workflow run {} in a caller's transaction names no version",
            first.workflow_run_id
        );
    };
    assert!(
        items
            .iter()
            .all(|item| item.workflow_name == first.workflow_name && item.version == first.version),
        "a call in a caller's transaction starts runs of two versions"
    );
    (&first.workflow_name, version)
}

fn bound(wanted: &WantedPairs) -> BoundStatement<'_> {
    ENSURE_START_ROUTE_PAIRS
        .bind()
        .value(&wanted.workflow_name)
        .value(&wanted.version)
        .value(&wanted.given)
        .value(&wanted.of_version)
        .finish()
}

/// Writes the route priority pairs of `items`, before the caller's statements,
/// in an autocommit statement on `pool`.
///
/// Errors: a failed checkout or statement. The caller's transaction is not
/// touched.
pub(crate) async fn ensure_start_route_pairs(
    pool: &CorePool,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
) -> Result<(), BrokerError> {
    let wanted = wanted_pairs(items);
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &ENSURE_START_ROUTE_PAIRS, deadline)
        .await
        .map_err(BrokerError::from)?;
    let _no_rows = query_on(&mut conn, log, &bound(&wanted), deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

/// Writes the route priority pairs of `items` in the open transaction `tx` of a
/// database step, as its sends do: in an isolated child process that transaction
/// holds the only connection. A pair that exists is not written.
///
/// Errors: a failed statement; `tx` is aborted then.
pub(crate) async fn ensure_start_route_pairs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let wanted = wanted_pairs(items);
    let _no_rows = query_in(tx, log, &bound(&wanted), deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}
