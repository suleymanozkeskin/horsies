//! Many runs by the leaf tables that hold their rows, so that one statement
//! reads all the runs of one leaf.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use uuid::Uuid;

use crate::broker::claims::retention_leaf_name;
use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};

/// The runs of one leaf table: one retention class, and ids of one id range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafGroup {
    pub leaf: String,
    pub retention_class_id: i16,
    /// The ids of the runs, each once, in ascending order.
    pub ids: Vec<Uuid>,
}

/// The runs `runs` (an id with its retention class) by their leaf of `table`,
/// in ascending order of class and leaf name. A run whose class is not in
/// `classes` is in no group: a class that is not registered has no leaf. Pure.
///
/// Errors: an id that names no time, so no leaf.
pub fn groups_by_leaf(
    table: &str,
    runs: impl IntoIterator<Item = (Uuid, i16)>,
    classes: &HashMap<i16, RetentionClassMeta>,
) -> Result<Vec<LeafGroup>, BrokerError> {
    let mut ids_of_leaf: BTreeMap<(i16, String), BTreeSet<Uuid>> = BTreeMap::new();
    for (id, class_id) in runs {
        let Some(&meta) = classes.get(&class_id) else {
            continue;
        };
        let leaf = retention_leaf_name(table, id, class_id, meta)?;
        ids_of_leaf.entry((class_id, leaf)).or_default().insert(id);
    }
    Ok(ids_of_leaf
        .into_iter()
        .map(|((retention_class_id, leaf), ids)| LeafGroup {
            leaf,
            retention_class_id,
            ids: ids.into_iter().collect(),
        })
        .collect())
}

static HOLD_LEAVES: TypedStatement = TypedStatement::new(
    "change_waiters_hold_leaves",
    "SELECT l.leaf FROM pg_catalog.unnest($1::text[]) AS l(leaf) \
     WHERE perennial.perennial_hold_leaf(l.leaf)",
    &[ParameterType::TextArray],
);

/// Holds the leaf tables `leaves` to the end of `tx`, in their order, and gives
/// those that exist. The first one of each id range is its leaf of
/// [`FIRST_TABLE_OF_A_DROP`](crate::history::names::FIRST_TABLE_OF_A_DROP): with
/// another leaf first, `tx` and the drop of the range can wait for each other. A statement that names a table that does not exist aborts its
/// transaction, and the drop of an id range takes its leaves away between two
/// statements, so a caller asks this before it reads them.
pub async fn hold_leaves_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &[String],
    deadline: WorkDeadline,
) -> Result<BTreeSet<String>, BrokerError> {
    if leaves.is_empty() {
        return Ok(BTreeSet::new());
    }
    let statement = HOLD_LEAVES.bind().value(&leaves).finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let mut present = BTreeSet::new();
    for row in &rows {
        present.insert(column::<String>(row, &HOLD_LEAVES, "leaf")?);
    }
    Ok(present)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A client UUIDv7 of the day `day` after 2026-01-01 and the number `n`.
    fn id_of_day(day: u64, n: u128) -> Uuid {
        let millis = u128::from(1_767_225_600_000 + day * 86_400_000);
        Uuid::from_u128((millis << 80) | (0x7 << 76) | (0b10 << 62) | n)
    }

    #[test]
    fn runs_of_one_class_and_one_id_range_are_one_group_with_each_id_once() {
        let classes = HashMap::from([
            (1, RetentionClassMeta::Period { leaf_days: 1 }),
            (2, RetentionClassMeta::Forever),
        ]);
        let first_day = [id_of_day(0, 1), id_of_day(0, 2)];
        let next_day = id_of_day(1, 3);
        let runs = [
            (first_day[1], 1),
            (next_day, 1),
            (first_day[0], 1),
            (first_day[1], 1),
            (next_day, 2),
            (next_day, 9),
        ];
        let groups = groups_by_leaf("perennial_task_runs", runs, &classes).expect("the leaves");
        let found: Vec<(i16, Vec<Uuid>)> = groups
            .iter()
            .map(|group| (group.retention_class_id, group.ids.clone()))
            .collect();
        assert_eq!(
            found,
            vec![
                (1, first_day.to_vec()),
                (1, vec![next_day]),
                (2, vec![next_day]),
            ],
            "the class 9 is not registered"
        );
        assert_ne!(groups[0].leaf, groups[1].leaf);
    }
}
