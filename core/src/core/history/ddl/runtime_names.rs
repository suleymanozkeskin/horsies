//! Runtime naming and non-blocking leaf DDL builders for period fact leaves
//! and sequenced event feed leaves.

use chrono::NaiveDate;

use crate::broker::contract_breach::ContractBreach;
use crate::core::history::ddl::classes::{built_identifier, class_partition_name};
use crate::core::history::names::{FactTableSpec, FEED_EVENTS};
use crate::core::history::periods::{boundary_uuid, leaf_name_date_suffix};
use crate::db::{PartitionDdl, SqlIdentifier};

/// Derives the period leaf relation name
/// `<table_name>_c<class_id>_<YYYYMMDD>` and validates that it fits PostgreSQL's
/// 63-byte identifier limit.
pub fn period_leaf_name(
    table_name: &str,
    class_id: i16,
    lower_date: NaiveDate,
) -> Result<SqlIdentifier, ContractBreach> {
    let class_parent = class_partition_name(table_name, class_id)?;
    let name = format!(
        "{}_{}",
        class_parent.as_str(),
        leaf_name_date_suffix(lower_date)
    );
    built_identifier("name of the period leaf", &name)
}

/// Derives the pre-validated range CHECK constraint name `<leaf>_range`.
pub fn leaf_range_constraint_name(leaf: &SqlIdentifier) -> Result<SqlIdentifier, ContractBreach> {
    built_identifier(
        "name of the range constraint",
        &format!("{}_range", leaf.as_str()),
    )
}

/// Derives the feed leaf relation name `perennial_feed_events_p<lower_position>`.
///
/// Errors: the position is below 1, the first position of the feed.
pub fn feed_leaf_name(lower_position: i64) -> Result<SqlIdentifier, ContractBreach> {
    if lower_position < 1 {
        return Err(ContractBreach::outside_its_set(
            "a feed leaf",
            "lower position",
            lower_position,
        ));
    }
    built_identifier(
        "name of the feed leaf",
        &format!("{FEED_EVENTS}_p{lower_position}"),
    )
}

/// The four DDL statements that create and non-blockingly attach one period
/// leaf partition. The range CHECK (`add_check`) lets the attach skip its
/// scan of the leaf; `drop_check` drops it after the attach, when the
/// partition bound holds the range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafAttachPlan {
    pub class_partition: SqlIdentifier,
    pub leaf: SqlIdentifier,
    pub constraint_name: SqlIdentifier,
    pub create_plain: PartitionDdl,
    pub add_check: PartitionDdl,
    pub attach: PartitionDdl,
    pub drop_check: PartitionDdl,
}

/// Builds the non-blocking leaf creation plan for `(spec, class_id, [lower_date, upper_date))`.
///
/// Errors: the window holds no day, or a name is no valid identifier.
pub fn build_leaf_attach_plan(
    spec: FactTableSpec,
    class_id: i16,
    lower_date: NaiveDate,
    upper_date: NaiveDate,
) -> Result<LeafAttachPlan, ContractBreach> {
    if lower_date >= upper_date {
        return Err(ContractBreach::impossible(
            format!(
                "a leaf of {} for the retention class {class_id}",
                spec.table_name
            ),
            format!("its window from {lower_date} to {upper_date} holds no day"),
        ));
    }
    let parent = built_identifier("fact table", spec.table_name)?;
    let id_column = built_identifier("id column", spec.id_column)?;
    let class_partition = class_partition_name(spec.table_name, class_id)?;
    let leaf = period_leaf_name(spec.table_name, class_id, lower_date)?;
    let constraint_name = leaf_range_constraint_name(&leaf)?;
    let lower_id = boundary_uuid(lower_date);
    let upper_id = boundary_uuid(upper_date);

    let create_plain = PartitionDdl::CreatePlainLeafLike {
        leaf: leaf.clone(),
        parent,
        storage: spec.storage,
    };
    let add_check = PartitionDdl::AddLeafRangeCheck {
        leaf: leaf.clone(),
        constraint_name: constraint_name.clone(),
        class_id,
        id_column,
        lower_id,
        upper_id,
    };
    let attach = PartitionDdl::AttachPartitionRange {
        class_partition: class_partition.clone(),
        leaf: leaf.clone(),
        lower_id,
        upper_id,
    };
    let drop_check = PartitionDdl::DropLeafRangeCheck {
        leaf: leaf.clone(),
        constraint_name: constraint_name.clone(),
    };

    Ok(LeafAttachPlan {
        class_partition,
        leaf,
        constraint_name,
        create_plain,
        add_check,
        attach,
        drop_check,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::names::{ALL_FACT_TABLES, WORKFLOW_FACT_TABLES};
    use crate::db::MAX_IDENTIFIER_BYTES;

    #[test]
    fn all_fourteen_fact_tables_fit_postgres_identifier_limit_with_range_check() {
        let lower = NaiveDate::from_ymd_opt(9999, 12, 30).unwrap();
        let upper = NaiveDate::from_ymd_opt(9999, 12, 31).unwrap();
        for spec in ALL_FACT_TABLES {
            let plan = build_leaf_attach_plan(spec, i16::MAX, lower, upper).unwrap();
            assert!(
                plan.class_partition.as_str().len() <= MAX_IDENTIFIER_BYTES,
                "{}",
                plan.class_partition
            );
            assert!(
                plan.leaf.as_str().len() <= MAX_IDENTIFIER_BYTES,
                "{}",
                plan.leaf
            );
            assert!(
                plan.constraint_name.as_str().len() <= MAX_IDENTIFIER_BYTES,
                "{}",
                plan.constraint_name
            );
        }
    }

    #[test]
    fn workflow_steps_attach_plan_sets_fillfactor_63_and_range_check() {
        let lower = NaiveDate::from_ymd_opt(2026, 12, 7).unwrap();
        let upper = NaiveDate::from_ymd_opt(2026, 12, 8).unwrap();
        let plan = build_leaf_attach_plan(WORKFLOW_FACT_TABLES[1], 3, lower, upper).unwrap();
        assert_eq!(
            plan.leaf.as_str(),
            "perennial_workflow_run_steps_c3_20261207"
        );
        assert!(plan.create_plain.sql().contains("fillfactor = 63"));
        assert!(plan
            .add_check
            .sql()
            .contains("CHECK (retention_class_id = 3 AND workflow_run_id >="));
        assert!(plan.attach.sql().contains(
            "ALTER TABLE perennial.perennial_workflow_run_steps_c3 \
             ATTACH PARTITION perennial.perennial_workflow_run_steps_c3_20261207"
        ));
        assert_eq!(
            plan.drop_check.sql(),
            "ALTER TABLE perennial.perennial_workflow_run_steps_c3_20261207 \
             DROP CONSTRAINT perennial_workflow_run_steps_c3_20261207_range"
        );
    }

    #[test]
    fn feed_leaf_names_validate_positive_positions() {
        assert_eq!(
            feed_leaf_name(1).unwrap().as_str(),
            "perennial_feed_events_p1"
        );
        assert_eq!(
            feed_leaf_name(67_108_865).unwrap().as_str(),
            "perennial_feed_events_p67108865"
        );
        assert_eq!(
            feed_leaf_name(i64::MAX).unwrap().as_str().len(),
            "perennial_feed_events_p".len() + i64::MAX.to_string().len()
        );
        assert!(feed_leaf_name(0).is_err());
        assert!(feed_leaf_name(-5).is_err());
    }
}
