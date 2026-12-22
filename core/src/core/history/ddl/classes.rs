//! Retention-class partition naming and class-level DDL builders.

use crate::core::history::errors::HistoryError;
use crate::core::history::names::FactTableSpec;
use crate::db::{PartitionDdl, SqlIdentifier};

pub const FOREVER_CLASS_KEY: &str = "forever";

/// Resolves an optional caller retention class key, defaulting to `forever`.
pub fn resolve_retention_class_key(requested: Option<&str>) -> &str {
    requested.unwrap_or(FOREVER_CLASS_KEY)
}

/// Derives the class partition relation name `<table_name>_c<class_id>` and
/// validates that it is a safe PostgreSQL identifier (`<= 63` bytes).
pub fn class_partition_name(
    table_name: &str,
    class_id: i16,
) -> Result<SqlIdentifier, HistoryError> {
    if class_id <= 0 {
        return Err(HistoryError::contract(format!(
            "retention_class_id must be positive, got {class_id}"
        )));
    }
    let name = format!("{table_name}_c{class_id}");
    SqlIdentifier::parse(&name).map_err(|error| {
        HistoryError::contract(format!(
            "class partition name {name:?} for table {table_name:?} is invalid: {error}"
        ))
    })
}

/// The two DDL statements that create one class partition as a plain table and
/// attach it to its fact table. The attach takes a lock that no writer of the
/// fact table waits for; `CREATE TABLE ... PARTITION OF` takes `ACCESS
/// EXCLUSIVE`, which waits for every open transaction that wrote to the fact
/// table while every later writer waits behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassPartitionPlan {
    /// The fact table.
    pub parent: SqlIdentifier,
    pub class_partition: SqlIdentifier,
    pub create_plain: PartitionDdl,
    pub attach: PartitionDdl,
}

/// The plan of the class partition of a period retention class (`kind = 1`):
/// a table that is partitioned by range, with no leaf. Pure.
///
/// Errors: a name of `spec` or the class id gives no valid identifier
/// ([`HistoryError::Contract`]).
pub fn period_class_partition_plan(
    spec: FactTableSpec,
    class_id: i16,
) -> Result<ClassPartitionPlan, HistoryError> {
    let parent = fact_table_name(spec)?;
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let range_column = SqlIdentifier::parse(spec.id_column).map_err(|error| {
        HistoryError::contract(format!(
            "invalid range column {:?}: {error}",
            spec.id_column
        ))
    })?;
    let create_plain = PartitionDdl::CreatePlainClassRange {
        class_partition: class_partition.clone(),
        parent: parent.clone(),
        range_column,
    };
    Ok(attached_as_class(
        parent,
        class_partition,
        class_id,
        create_plain,
    ))
}

/// The plan of the class partition of a forever retention class (`kind = 2`):
/// one leaf with the storage profile of the fact table. Pure.
///
/// Errors: as [`period_class_partition_plan`].
pub fn forever_class_partition_plan(
    spec: FactTableSpec,
    class_id: i16,
) -> Result<ClassPartitionPlan, HistoryError> {
    let parent = fact_table_name(spec)?;
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let create_plain = PartitionDdl::CreatePlainLeafLike {
        leaf: class_partition.clone(),
        parent: parent.clone(),
        storage: spec.storage,
    };
    Ok(attached_as_class(
        parent,
        class_partition,
        class_id,
        create_plain,
    ))
}

/// The plan that runs `create_plain` and attaches its table as the partition of
/// `class_id`. Pure.
fn attached_as_class(
    parent: SqlIdentifier,
    class_partition: SqlIdentifier,
    class_id: i16,
    create_plain: PartitionDdl,
) -> ClassPartitionPlan {
    let attach = PartitionDdl::AttachPartitionList {
        parent: parent.clone(),
        class_partition: class_partition.clone(),
        class_id,
    };
    ClassPartitionPlan {
        parent,
        class_partition,
        create_plain,
        attach,
    }
}

/// The name of the fact table of `spec`. Pure.
fn fact_table_name(spec: FactTableSpec) -> Result<SqlIdentifier, HistoryError> {
    SqlIdentifier::parse(spec.table_name).map_err(|error| {
        HistoryError::contract(format!(
            "invalid parent table {:?}: {error}",
            spec.table_name
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::names::ALL_FACT_TABLES;
    use crate::db::MAX_IDENTIFIER_BYTES;

    #[test]
    fn class_keys_and_resolution_are_pinned() {
        assert_eq!(resolve_retention_class_key(None), FOREVER_CLASS_KEY);
        assert_eq!(
            resolve_retention_class_key(Some("standard_7d")),
            "standard_7d"
        );
    }

    #[test]
    fn all_fourteen_fact_tables_build_valid_class_partitions_up_to_i16_max() {
        for spec in ALL_FACT_TABLES {
            let ident = class_partition_name(spec.table_name, i16::MAX).unwrap();
            assert!(
                ident.as_str().len() <= MAX_IDENTIFIER_BYTES,
                "{ident} exceeded 63 bytes"
            );
            let period = period_class_partition_plan(spec, 3).unwrap();
            assert!(period.create_plain.sql().contains("PARTITION BY RANGE"));
            let forever = forever_class_partition_plan(spec, 4).unwrap();
            assert!(forever
                .create_plain
                .sql()
                .contains(spec.storage.with_clause()));
            for (plan, class_id) in [(period, 3), (forever, 4)] {
                assert_eq!(plan.parent.as_str(), spec.table_name);
                assert_eq!(
                    plan.attach.sql(),
                    format!(
                        "ALTER TABLE horsies.{0} ATTACH PARTITION horsies.{0}_c{class_id} \
                         FOR VALUES IN ({class_id})",
                        spec.table_name
                    )
                );
                for ddl in [&plan.create_plain, &plan.attach] {
                    assert!(!ddl.sql().contains("PARTITION OF"), "{}", ddl.sql());
                }
            }
        }
        assert!(class_partition_name("horsies_task_runs", 0).is_err());
        assert!(class_partition_name("horsies_task_runs", -1).is_err());
    }
}
