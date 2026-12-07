//! Retention-class partition naming and class-level DDL builders.

use crate::core::history::errors::HistoryError;
use crate::core::history::names::FactTableSpec;
use crate::core::history::periods::RetentionDays;
use crate::db::{PartitionDdl, SqlIdentifier};

pub const FOREVER_CLASS_KEY: &str = "forever";
pub const DEFAULT_RETENTION_CLASS_KEY: &str = "standard_30d";
pub const DEFAULT_RETENTION_DAYS: RetentionDays = RetentionDays::DEFAULT;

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

/// Builds the DDL that creates the RANGE-subpartitioned class partition for a
/// period retention class (`kind = 1`).
pub fn create_period_class_partition_ddl(
    spec: FactTableSpec,
    class_id: i16,
) -> Result<PartitionDdl, HistoryError> {
    let parent = SqlIdentifier::parse(spec.table_name).map_err(|error| {
        HistoryError::contract(format!(
            "invalid parent table {:?}: {error}",
            spec.table_name
        ))
    })?;
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let range_column = SqlIdentifier::parse(spec.id_column).map_err(|error| {
        HistoryError::contract(format!(
            "invalid range column {:?}: {error}",
            spec.id_column
        ))
    })?;
    Ok(PartitionDdl::CreateClassPartitionRange {
        parent,
        class_partition,
        class_id,
        range_column,
    })
}

/// Builds the DDL that creates the single leaf partition for a forever
/// retention class (`kind = 2`) with the fact table's storage profile.
pub fn create_forever_class_partition_ddl(
    spec: FactTableSpec,
    class_id: i16,
) -> Result<PartitionDdl, HistoryError> {
    let parent = SqlIdentifier::parse(spec.table_name).map_err(|error| {
        HistoryError::contract(format!(
            "invalid parent table {:?}: {error}",
            spec.table_name
        ))
    })?;
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    Ok(PartitionDdl::CreateClassPartitionForever {
        parent,
        class_partition,
        class_id,
        storage: spec.storage,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::names::ALL_FACT_TABLES;
    use crate::db::MAX_IDENTIFIER_BYTES;

    #[test]
    fn class_keys_and_resolution_are_pinned() {
        assert_eq!(DEFAULT_RETENTION_CLASS_KEY, "standard_30d");
        assert_eq!(
            DEFAULT_RETENTION_DAYS.class_key(),
            DEFAULT_RETENTION_CLASS_KEY
        );
        assert_eq!(resolve_retention_class_key(None), FOREVER_CLASS_KEY);
        assert_eq!(
            resolve_retention_class_key(Some("standard_7d")),
            "standard_7d"
        );
    }

    #[test]
    fn all_thirteen_fact_tables_build_valid_class_partitions_up_to_i16_max() {
        for spec in ALL_FACT_TABLES {
            let ident = class_partition_name(spec.table_name, i16::MAX).unwrap();
            assert!(
                ident.as_str().len() <= MAX_IDENTIFIER_BYTES,
                "{ident} exceeded 63 bytes"
            );
            let period_ddl = create_period_class_partition_ddl(spec, 3).unwrap();
            assert!(period_ddl.sql().contains("PARTITION BY RANGE"));
            let forever_ddl = create_forever_class_partition_ddl(spec, 4).unwrap();
            assert!(forever_ddl.sql().contains(spec.storage.with_clause()));
        }
        assert!(class_partition_name("horsies_task_runs", 0).is_err());
        assert!(class_partition_name("horsies_task_runs", -1).is_err());
    }
}
