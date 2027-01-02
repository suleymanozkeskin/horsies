//! Retention-class partition naming and class-level DDL builders.

use crate::broker::contract_breach::ContractBreach;
use crate::history::names::FactTableSpec;
use perennial_core_db::db::{PartitionDdl, SqlIdentifier};
use perennial_core_model::core::periods::FOREVER_CLASS_KEY;

/// Resolves an optional caller retention class key, defaulting to `forever`.
pub fn resolve_retention_class_key(requested: Option<&str>) -> &str {
    requested.unwrap_or(FOREVER_CLASS_KEY)
}

/// The text `name`, which Perennial built or defines for `what`, as an SQL
/// identifier. Pure.
///
/// Errors: `name` is no identifier that PostgreSQL holds whole.
pub(crate) fn built_identifier(what: &str, name: &str) -> Result<SqlIdentifier, ContractBreach> {
    SqlIdentifier::parse(name)
        .map_err(|cause| ContractBreach::does_not_encode(format!("the {what} {name:?}"), cause))
}

/// The name `<table_name>_c<class_id>` of a class partition. Pure.
///
/// Errors: the class id is not positive, or the name is longer than an
/// identifier of PostgreSQL.
pub fn class_partition_name(
    table_name: &str,
    class_id: i16,
) -> Result<SqlIdentifier, ContractBreach> {
    if class_id <= 0 {
        return Err(ContractBreach::outside_its_set(
            format!("a partition of {table_name}"),
            "retention class",
            class_id,
        ));
    }
    built_identifier(
        "name of the class partition",
        &format!("{table_name}_c{class_id}"),
    )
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
/// Errors: a name of `spec` or the class id gives no valid identifier.
pub fn period_class_partition_plan(
    spec: FactTableSpec,
    class_id: i16,
) -> Result<ClassPartitionPlan, ContractBreach> {
    let parent = built_identifier("fact table", spec.table_name)?;
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let range_column = built_identifier("range column", spec.id_column)?;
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
) -> Result<ClassPartitionPlan, ContractBreach> {
    let parent = built_identifier("fact table", spec.table_name)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::names::ALL_FACT_TABLES;
    use perennial_core_db::db::MAX_IDENTIFIER_BYTES;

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
                        "ALTER TABLE perennial.{0} ATTACH PARTITION perennial.{0}_c{class_id} \
                         FOR VALUES IN ({class_id})",
                        spec.table_name
                    )
                );
                for ddl in [&plan.create_plain, &plan.attach] {
                    assert!(!ddl.sql().contains("PARTITION OF"), "{}", ddl.sql());
                }
            }
        }
        assert!(class_partition_name("perennial_task_runs", 0).is_err());
        assert!(class_partition_name("perennial_task_runs", -1).is_err());
    }
}
