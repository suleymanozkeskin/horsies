//! Whether a forever retention class is open: its class partitions exist.
//!
//! A period class admits a run when the range of the run id is open. A forever
//! class has no range: it has one permanent partition in each fact table of its
//! family. The coverage pass of a worker creates them after the class is
//! registered. Until then an insert of a run finds no partition, so the class
//! is not open, as a period class with no range is not.
//!
//! A class partition is created and attached in one transaction and never
//! detached. So a pool asks about a class until it finds it open, and never
//! again ([`RetentionClassCache`](crate::broker::retention_class_cache)).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::history::names::fact_tables_for_family;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::RetentionFamily;

/// The SQL text of the count of the fact tables that have no class partition of
/// a retention class: 0 for a forever class that is open. `$tables` is the SQL
/// text of the fact table names, a text array ([`fact_table_names`]); `$class`
/// is the SQL text of the class id.
macro_rules! sql_missing_class_partitions {
    ($tables:literal, $class:literal) => {
        concat!(
            "(SELECT count(*)::integer FROM pg_catalog.unnest(",
            $tables,
            "::text[]) AS fact(table_name) \
              WHERE to_regclass('perennial.' || fact.table_name || '_c' || ",
            $class,
            "::text) IS NULL)"
        )
    };
}
pub(crate) use sql_missing_class_partitions;

static OPEN_FOREVER_CLASSES: TypedStatement = TypedStatement::new(
    "partition_open_forever_classes",
    concat!(
        "SELECT asked.retention_class_id \
         FROM pg_catalog.unnest($1::smallint[]) AS asked(retention_class_id) \
         WHERE ",
        sql_missing_class_partitions!("$2", "asked.retention_class_id"),
        " = 0",
    ),
    &[ParameterType::Int2Array, ParameterType::TextArray],
);

/// The names of the fact tables of `family`, as the statements of
/// [`sql_missing_class_partitions`] take them. Pure.
pub(crate) fn fact_table_names(family: RetentionFamily) -> Vec<String> {
    fact_tables_for_family(family)
        .iter()
        .map(|spec| spec.table_name.to_owned())
        .collect()
}

/// The classes among `classes`, forever classes of `family`, that are not open
/// yet. Asks the server only about the classes that the pool of `tx` has not
/// found open before, and remembers those that it finds open.
///
/// Errors: the statement failed, or a row did not decode ([`BrokerError`]).
#[compiled_once]
pub(crate) async fn unopened_forever_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    classes: &BTreeSet<i16>,
    deadline: WorkDeadline,
) -> Result<BTreeSet<i16>, BrokerError> {
    let asked = tx.retention_class_cache().not_found_open(classes);
    if asked.is_empty() {
        return Ok(BTreeSet::new());
    }
    let tables = fact_table_names(family);
    let bound = OPEN_FOREVER_CLASSES
        .bind()
        .value(&asked)
        .value(&tables)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let mut open = BTreeSet::new();
    for row in &rows {
        open.insert(column::<i16>(
            row,
            &OPEN_FOREVER_CLASSES,
            "retention_class_id",
        )?);
    }
    tx.retention_class_cache().remember_open(&open);
    Ok(asked
        .into_iter()
        .filter(|class| !open.contains(class))
        .collect())
}
