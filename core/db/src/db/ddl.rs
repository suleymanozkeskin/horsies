//! Partition DDL: runtime-rendered statements for partition class setup, leaf
//! creation, non-blocking attach, concurrent detach, drop, and leaf analysis.
//!
//! Every relation name is rendered in the schema `perennial`
//! ([`crate::db::PERENNIAL_SCHEMA`]), so the statement creates and names the
//! relation there whatever the search path of the session; a constraint
//! name takes no schema (it belongs to its table).
//!
//! All statement texts are safe by construction:
//! - every relation, column, and constraint name is a validated
//!   [`SqlIdentifier`] (unquoted lowercase ASCII identifier, at most 63 bytes);
//! - every leaf storage profile is drawn from the closed
//!   [`LeafStorageProfile`] enum;
//! - every bound value is a typed integer or [`Uuid`].
//!
//! [`crate::db::PooledConnection::run_partition_ddl`] executes any variant in
//! autocommit. [`crate::db::Transaction::run_partition_ddl`] executes the
//! variants that PostgreSQL permits inside a transaction block (class/leaf
//! creation, constraint addition, partition attach, and table drop); concurrent
//! detach, detach finalization, and `ANALYZE` remain autocommit-only on
//! [`crate::db::PooledConnection`].

use std::fmt;

use uuid::Uuid;

/// The longest identifier that PostgreSQL keeps without truncation
/// (`NAMEDATALEN` - 1).
pub const MAX_IDENTIFIER_BYTES: usize = 63;

/// An unquoted SQL identifier: a lowercase ASCII letter, then lowercase ASCII
/// letters, digits and `_`, at most [`MAX_IDENTIFIER_BYTES`] bytes. Such a
/// name means the same relation quoted or unquoted, so it goes into a
/// statement text as it is.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SqlIdentifier(String);

/// Why a text is not an unquoted SQL identifier.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SqlIdentifierError {
    #[error("an SQL identifier must not be empty")]
    Empty,
    #[error("SQL identifier {text:?} has {bytes} bytes; at most 63 are allowed")]
    TooLong { text: String, bytes: usize },
    #[error("SQL identifier {text:?} must start with a lowercase ASCII letter")]
    BadFirstCharacter { text: String },
    #[error(
        "SQL identifier {text:?} contains {character:?}; only lowercase ASCII letters, digits \
         and `_` are allowed"
    )]
    BadCharacter { text: String, character: char },
}

impl SqlIdentifier {
    /// Checks `text` and keeps it.
    ///
    /// Errors: [`SqlIdentifierError`] names the rule that `text` breaks.
    pub fn parse(text: &str) -> Result<SqlIdentifier, SqlIdentifierError> {
        let Some(first) = text.chars().next() else {
            return Err(SqlIdentifierError::Empty);
        };
        if text.len() > MAX_IDENTIFIER_BYTES {
            return Err(SqlIdentifierError::TooLong {
                text: text.to_owned(),
                bytes: text.len(),
            });
        }
        if !first.is_ascii_lowercase() {
            return Err(SqlIdentifierError::BadFirstCharacter {
                text: text.to_owned(),
            });
        }
        match text.chars().find(|character| {
            !(character.is_ascii_lowercase() || character.is_ascii_digit() || *character == '_')
        }) {
            Some(character) => Err(SqlIdentifierError::BadCharacter {
                text: text.to_owned(),
                character,
            }),
            None => Ok(SqlIdentifier(text.to_owned())),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SqlIdentifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Closed set of PostgreSQL leaf storage parameter profiles for partitioned
/// fact tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LeafStorageProfile {
    /// Append-only fact tables: packed pages with insert-driven autovacuum
    /// and eager freezing.
    AppendOnly,
    /// `perennial_workflow_runs`: HOT update room on state transitions.
    WorkflowRuns,
    /// `perennial_workflow_run_steps`: 63% fillfactor so pending rows grow in
    /// place through completion as HOT updates.
    WorkflowRunSteps,
    /// `perennial_workflow_run_signals`: 90% fillfactor for single consumption
    /// update.
    WorkflowRunSignals,
}

impl LeafStorageProfile {
    /// The storage parameter list placed inside `WITH (...)`.
    pub const fn with_clause(self) -> &'static str {
        match self {
            LeafStorageProfile::AppendOnly => {
                "fillfactor = 100, autovacuum_vacuum_insert_scale_factor = 0, \
                 autovacuum_vacuum_insert_threshold = 100000, autovacuum_freeze_min_age = 0"
            }
            LeafStorageProfile::WorkflowRuns => {
                "fillfactor = 70, autovacuum_vacuum_insert_scale_factor = 0"
            }
            LeafStorageProfile::WorkflowRunSteps => {
                "fillfactor = 63, autovacuum_vacuum_insert_scale_factor = 0"
            }
            LeafStorageProfile::WorkflowRunSignals => {
                "fillfactor = 90, autovacuum_vacuum_insert_scale_factor = 0"
            }
        }
    }

    /// Expected `fillfactor` value for this profile.
    pub const fn fillfactor(self) -> u8 {
        match self {
            LeafStorageProfile::AppendOnly => 100,
            LeafStorageProfile::WorkflowRuns => 70,
            LeafStorageProfile::WorkflowRunSteps => 63,
            LeafStorageProfile::WorkflowRunSignals => 90,
        }
    }
}

/// Safe-by-construction partition DDL statements issued by the partition
/// manager.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartitionDdl {
    /// `CREATE TABLE IF NOT EXISTS <class_partition> (LIKE <parent> INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) PARTITION BY RANGE (<range_column>)`:
    /// the class partition of a period class, not attached yet.
    CreatePlainClassRange {
        class_partition: SqlIdentifier,
        parent: SqlIdentifier,
        range_column: SqlIdentifier,
    },
    /// `CREATE TABLE IF NOT EXISTS <leaf> (LIKE <parent> INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) WITH (<storage>)`
    CreatePlainLeafLike {
        leaf: SqlIdentifier,
        parent: SqlIdentifier,
        storage: LeafStorageProfile,
    },
    /// `ALTER TABLE <leaf> ADD CONSTRAINT <constraint_name> CHECK (retention_class_id = <class_id> AND <id_column> >= '<lower_id>'::uuid AND <id_column> < '<upper_id>'::uuid)`
    AddLeafRangeCheck {
        leaf: SqlIdentifier,
        constraint_name: SqlIdentifier,
        class_id: i16,
        id_column: SqlIdentifier,
        lower_id: Uuid,
        upper_id: Uuid,
    },
    /// `ALTER TABLE <parent> ATTACH PARTITION <class_partition> FOR VALUES IN (<class_id>)`
    AttachPartitionList {
        parent: SqlIdentifier,
        class_partition: SqlIdentifier,
        class_id: i16,
    },
    /// `ALTER TABLE <class_partition> ATTACH PARTITION <leaf> FOR VALUES FROM ('<lower_id>') TO ('<upper_id>')`
    AttachPartitionRange {
        class_partition: SqlIdentifier,
        leaf: SqlIdentifier,
        lower_id: Uuid,
        upper_id: Uuid,
    },
    /// `ALTER TABLE <leaf> DROP CONSTRAINT <constraint_name>`: drops the range
    /// CHECK of [`PartitionDdl::AddLeafRangeCheck`] after the attach. The
    /// partition bound of the attached leaf holds the same range, and
    /// PostgreSQL reads the stored text of every CHECK of a table again in
    /// each statement that writes the table.
    DropLeafRangeCheck {
        leaf: SqlIdentifier,
        constraint_name: SqlIdentifier,
    },
    /// `ALTER TABLE <parent> DETACH PARTITION <leaf> CONCURRENTLY`: the
    /// non-blocking detach of an attached leaf (autocommit only).
    DetachConcurrently {
        parent: SqlIdentifier,
        leaf: SqlIdentifier,
    },
    /// `ALTER TABLE <parent> DETACH PARTITION <leaf> FINALIZE`: completes a
    /// concurrent detach that timed out or was interrupted (autocommit only).
    DetachFinalize {
        parent: SqlIdentifier,
        leaf: SqlIdentifier,
    },
    /// `DROP TABLE IF EXISTS <table>`
    DropTableIfExists { table: SqlIdentifier },
    /// `ANALYZE <table>` (autocommit only).
    AnalyzeTable { table: SqlIdentifier },
}

impl PartitionDdl {
    /// Whether this DDL statement may run inside an explicit transaction block.
    ///
    /// `DetachConcurrently` and `DetachFinalize` are forbidden inside a
    /// transaction block by PostgreSQL, and `AnalyzeTable` is restricted to
    /// autocommit so statistics refreshes do not hold open transactions.
    pub const fn allowed_in_transaction(&self) -> bool {
        match self {
            PartitionDdl::CreatePlainClassRange { .. }
            | PartitionDdl::CreatePlainLeafLike { .. }
            | PartitionDdl::AddLeafRangeCheck { .. }
            | PartitionDdl::AttachPartitionList { .. }
            | PartitionDdl::AttachPartitionRange { .. }
            | PartitionDdl::DropLeafRangeCheck { .. }
            | PartitionDdl::DropTableIfExists { .. } => true,
            PartitionDdl::DetachConcurrently { .. }
            | PartitionDdl::DetachFinalize { .. }
            | PartitionDdl::AnalyzeTable { .. } => false,
        }
    }

    /// The name of the statement in errors and logs.
    pub const fn name(&self) -> &'static str {
        match self {
            PartitionDdl::CreatePlainClassRange { .. } => "create_plain_class_range",
            PartitionDdl::CreatePlainLeafLike { .. } => "create_plain_leaf_like",
            PartitionDdl::AddLeafRangeCheck { .. } => "add_leaf_range_check",
            PartitionDdl::AttachPartitionList { .. } => "attach_partition_list",
            PartitionDdl::AttachPartitionRange { .. } => "attach_partition_range",
            PartitionDdl::DropLeafRangeCheck { .. } => "drop_leaf_range_check",
            PartitionDdl::DetachConcurrently { .. } => "detach_partition_concurrently",
            PartitionDdl::DetachFinalize { .. } => "detach_partition_finalize",
            PartitionDdl::DropTableIfExists { .. } => "drop_table_if_exists",
            PartitionDdl::AnalyzeTable { .. } => "analyze_table",
        }
    }

    /// Renders the SQL statement text.
    pub fn sql(&self) -> String {
        match self {
            PartitionDdl::CreatePlainClassRange {
                class_partition,
                parent,
                range_column,
            } => format!(
                "CREATE TABLE IF NOT EXISTS perennial.{class_partition} \
                 (LIKE perennial.{parent} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) \
                 PARTITION BY RANGE ({range_column})"
            ),
            PartitionDdl::CreatePlainLeafLike {
                leaf,
                parent,
                storage,
            } => format!(
                "CREATE TABLE IF NOT EXISTS perennial.{leaf} \
                 (LIKE perennial.{parent} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) \
                 WITH ({})",
                storage.with_clause()
            ),
            PartitionDdl::AddLeafRangeCheck {
                leaf,
                constraint_name,
                class_id,
                id_column,
                lower_id,
                upper_id,
            } => format!(
                "ALTER TABLE perennial.{leaf} ADD CONSTRAINT {constraint_name} \
                 CHECK (retention_class_id = {class_id} \
                 AND {id_column} >= '{lower_id}'::uuid \
                 AND {id_column} < '{upper_id}'::uuid)"
            ),
            PartitionDdl::AttachPartitionList {
                parent,
                class_partition,
                class_id,
            } => format!(
                "ALTER TABLE perennial.{parent} ATTACH PARTITION perennial.{class_partition} \
                 FOR VALUES IN ({class_id})"
            ),
            PartitionDdl::AttachPartitionRange {
                class_partition,
                leaf,
                lower_id,
                upper_id,
            } => format!(
                "ALTER TABLE perennial.{class_partition} ATTACH PARTITION perennial.{leaf} \
                 FOR VALUES FROM ('{lower_id}') TO ('{upper_id}')"
            ),
            PartitionDdl::DropLeafRangeCheck {
                leaf,
                constraint_name,
            } => format!("ALTER TABLE perennial.{leaf} DROP CONSTRAINT {constraint_name}"),
            PartitionDdl::DetachConcurrently { parent, leaf } => {
                format!("ALTER TABLE perennial.{parent} DETACH PARTITION perennial.{leaf} CONCURRENTLY")
            }
            PartitionDdl::DetachFinalize { parent, leaf } => {
                format!("ALTER TABLE perennial.{parent} DETACH PARTITION perennial.{leaf} FINALIZE")
            }
            PartitionDdl::DropTableIfExists { table } => {
                format!("DROP TABLE IF EXISTS perennial.{table}")
            }
            PartitionDdl::AnalyzeTable { table } => {
                format!("ANALYZE perennial.{table}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identifier(text: &str) -> SqlIdentifier {
        SqlIdentifier::parse(text).expect("a valid identifier")
    }

    #[test]
    fn a_lowercase_identifier_is_kept_as_it_is() {
        let parsed = identifier("perennial_workflow_run_steps_c3_20261207");
        assert_eq!(parsed.as_str(), "perennial_workflow_run_steps_c3_20261207");
        assert_eq!(parsed.to_string(), parsed.as_str());
        assert!(SqlIdentifier::parse(&"a".repeat(MAX_IDENTIFIER_BYTES)).is_ok());
    }

    #[test]
    fn each_broken_rule_is_named() {
        assert_eq!(SqlIdentifier::parse(""), Err(SqlIdentifierError::Empty));
        assert!(matches!(
            SqlIdentifier::parse(&"a".repeat(MAX_IDENTIFIER_BYTES + 1)),
            Err(SqlIdentifierError::TooLong { bytes: 64, .. })
        ));
        for text in ["_leaf", "1leaf", "Leaf"] {
            assert!(
                matches!(
                    SqlIdentifier::parse(text),
                    Err(SqlIdentifierError::BadFirstCharacter { .. })
                ),
                "{text}"
            );
        }
        for (text, character) in [
            ("leaf name", ' '),
            ("leaf;drop", ';'),
            ("leaf\"x", '"'),
            ("leafX", 'X'),
            ("leaf-1", '-'),
            ("lеaf", 'е'),
        ] {
            assert_eq!(
                SqlIdentifier::parse(text),
                Err(SqlIdentifierError::BadCharacter {
                    text: text.to_owned(),
                    character,
                }),
                "{text}"
            );
        }
    }

    #[test]
    fn storage_profiles_render_exact_reloptions() {
        assert_eq!(
            LeafStorageProfile::AppendOnly.with_clause(),
            "fillfactor = 100, autovacuum_vacuum_insert_scale_factor = 0, \
             autovacuum_vacuum_insert_threshold = 100000, autovacuum_freeze_min_age = 0"
        );
        assert_eq!(
            LeafStorageProfile::WorkflowRuns.with_clause(),
            "fillfactor = 70, autovacuum_vacuum_insert_scale_factor = 0"
        );
        assert_eq!(
            LeafStorageProfile::WorkflowRunSteps.with_clause(),
            "fillfactor = 63, autovacuum_vacuum_insert_scale_factor = 0"
        );
        assert_eq!(
            LeafStorageProfile::WorkflowRunSignals.with_clause(),
            "fillfactor = 90, autovacuum_vacuum_insert_scale_factor = 0"
        );
        assert_eq!(LeafStorageProfile::AppendOnly.fillfactor(), 100);
        assert_eq!(LeafStorageProfile::WorkflowRuns.fillfactor(), 70);
        assert_eq!(LeafStorageProfile::WorkflowRunSteps.fillfactor(), 63);
        assert_eq!(LeafStorageProfile::WorkflowRunSignals.fillfactor(), 90);
    }

    #[test]
    fn every_partition_ddl_variant_renders_exact_sql_and_transaction_policy() {
        let lower = Uuid::parse_str("019af9bb-2000-0000-0000-000000000000").unwrap();
        let upper = Uuid::parse_str("019afeda-c000-0000-0000-000000000000").unwrap();

        let class_range = PartitionDdl::CreatePlainClassRange {
            class_partition: identifier("perennial_workflow_run_steps_c3"),
            parent: identifier("perennial_workflow_run_steps"),
            range_column: identifier("workflow_run_id"),
        };
        assert!(class_range.allowed_in_transaction());
        assert_eq!(class_range.name(), "create_plain_class_range");
        assert_eq!(
            class_range.sql(),
            "CREATE TABLE IF NOT EXISTS perennial.perennial_workflow_run_steps_c3 \
             (LIKE perennial.perennial_workflow_run_steps INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) \
             PARTITION BY RANGE (workflow_run_id)"
        );

        let class_attach = PartitionDdl::AttachPartitionList {
            parent: identifier("perennial_workflow_run_steps"),
            class_partition: identifier("perennial_workflow_run_steps_c3"),
            class_id: 3,
        };
        assert!(class_attach.allowed_in_transaction());
        assert_eq!(class_attach.name(), "attach_partition_list");
        assert_eq!(
            class_attach.sql(),
            "ALTER TABLE perennial.perennial_workflow_run_steps \
             ATTACH PARTITION perennial.perennial_workflow_run_steps_c3 FOR VALUES IN (3)"
        );

        let plain_leaf = PartitionDdl::CreatePlainLeafLike {
            leaf: identifier("perennial_workflow_run_steps_c3_20261207"),
            parent: identifier("perennial_workflow_run_steps"),
            storage: LeafStorageProfile::WorkflowRunSteps,
        };
        assert!(plain_leaf.allowed_in_transaction());
        assert_eq!(plain_leaf.name(), "create_plain_leaf_like");
        assert_eq!(
            plain_leaf.sql(),
            "CREATE TABLE IF NOT EXISTS perennial.perennial_workflow_run_steps_c3_20261207 \
             (LIKE perennial.perennial_workflow_run_steps INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMPRESSION) \
             WITH (fillfactor = 63, autovacuum_vacuum_insert_scale_factor = 0)"
        );

        let range_check = PartitionDdl::AddLeafRangeCheck {
            leaf: identifier("perennial_workflow_run_steps_c3_20261207"),
            constraint_name: identifier("perennial_workflow_run_steps_c3_20261207_range"),
            class_id: 3,
            id_column: identifier("workflow_run_id"),
            lower_id: lower,
            upper_id: upper,
        };
        assert!(range_check.allowed_in_transaction());
        assert_eq!(range_check.name(), "add_leaf_range_check");
        assert_eq!(
            range_check.sql(),
            "ALTER TABLE perennial.perennial_workflow_run_steps_c3_20261207 \
             ADD CONSTRAINT perennial_workflow_run_steps_c3_20261207_range \
             CHECK (retention_class_id = 3 \
             AND workflow_run_id >= '019af9bb-2000-0000-0000-000000000000'::uuid \
             AND workflow_run_id < '019afeda-c000-0000-0000-000000000000'::uuid)"
        );

        let attach = PartitionDdl::AttachPartitionRange {
            class_partition: identifier("perennial_workflow_run_steps_c3"),
            leaf: identifier("perennial_workflow_run_steps_c3_20261207"),
            lower_id: lower,
            upper_id: upper,
        };
        assert!(attach.allowed_in_transaction());
        assert_eq!(attach.name(), "attach_partition_range");
        assert_eq!(
            attach.sql(),
            "ALTER TABLE perennial.perennial_workflow_run_steps_c3 \
             ATTACH PARTITION perennial.perennial_workflow_run_steps_c3_20261207 \
             FOR VALUES FROM ('019af9bb-2000-0000-0000-000000000000') \
             TO ('019afeda-c000-0000-0000-000000000000')"
        );

        let detach_concurrently = PartitionDdl::DetachConcurrently {
            parent: identifier("perennial_workflow_run_steps_c3"),
            leaf: identifier("perennial_workflow_run_steps_c3_20261207"),
        };
        assert!(!detach_concurrently.allowed_in_transaction());
        assert_eq!(detach_concurrently.name(), "detach_partition_concurrently");
        assert_eq!(
            detach_concurrently.sql(),
            "ALTER TABLE perennial.perennial_workflow_run_steps_c3 \
             DETACH PARTITION perennial.perennial_workflow_run_steps_c3_20261207 CONCURRENTLY"
        );

        let detach_finalize = PartitionDdl::DetachFinalize {
            parent: identifier("perennial_workflow_run_steps_c3"),
            leaf: identifier("perennial_workflow_run_steps_c3_20261207"),
        };
        assert!(!detach_finalize.allowed_in_transaction());
        assert_eq!(detach_finalize.name(), "detach_partition_finalize");
        assert_eq!(
            detach_finalize.sql(),
            "ALTER TABLE perennial.perennial_workflow_run_steps_c3 \
             DETACH PARTITION perennial.perennial_workflow_run_steps_c3_20261207 FINALIZE"
        );

        let drop_table = PartitionDdl::DropTableIfExists {
            table: identifier("perennial_workflow_run_steps_c3_20261207"),
        };
        assert!(drop_table.allowed_in_transaction());
        assert_eq!(drop_table.name(), "drop_table_if_exists");
        assert_eq!(
            drop_table.sql(),
            "DROP TABLE IF EXISTS perennial.perennial_workflow_run_steps_c3_20261207"
        );

        let analyze = PartitionDdl::AnalyzeTable {
            table: identifier("perennial_workflow_run_steps_c3_20261207"),
        };
        assert!(!analyze.allowed_in_transaction());
        assert_eq!(analyze.name(), "analyze_table");
        assert_eq!(
            analyze.sql(),
            "ANALYZE perennial.perennial_workflow_run_steps_c3_20261207"
        );
    }
}
