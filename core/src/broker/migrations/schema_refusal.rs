//! Schema refusal reasons returned when a database is incompatible with this build.

fn shipped_versions() -> Vec<i64> {
    vec![1000]
}

/// A database that this build does not install into. The install changes
/// nothing, except before `IndexNameHeldElsewhere`: the migrations before
/// the refused one stay committed. Not retryable: the same database is
/// refused again.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRefusal {
    /// `horsies_schema_version` without `horsies_migrations`: a horsies 0.x
    /// Python schema.
    #[error(
        "the database holds a horsies 0.x schema (horsies_schema_version without \
         horsies_migrations; tables: {}); this build does not upgrade a 0.x database: drain it \
         and point the fleet at a new database",
        joined(.tables)
    )]
    ZeroXPython { tables: Vec<String> },
    /// `horsies_` tables with neither bookkeeping table.
    #[error(
        "the database holds horsies tables with no schema bookkeeping (tables: {})",
        joined(.tables)
    )]
    UnknownHorsiesObjects { tables: Vec<String> },
    /// The bookkeeping holds a version above the newest of this build, and
    /// the database is not this build's chain with later migrations of its
    /// own release line.
    #[error("database schema version {stored} is newer than this build supports ({own})")]
    SchemaNewer { stored: i64, own: i64 },
    /// The bookkeeping is not a start of this build's chain: it has no
    /// baseline row, a gap, or a version this build does not ship.
    #[error(
        "the schema bookkeeping holds migration versions this build does not ship (found: {}; \
         this build ships {})",
        listed(.versions),
        listed(&shipped_versions())
    )]
    ForeignMigrations { versions: Vec<i64> },
    /// A bookkeeping row is recorded as failed.
    #[error("schema migration {version} is recorded as failed")]
    MigrationIncomplete { version: i64 },
    /// The name of an index that migration `version` declares is held by a
    /// relation other than an index of its table.
    #[error(
        "index {index} of schema migration {version} is held by a relation other than an index \
         of {table}"
    )]
    IndexNameHeldElsewhere {
        version: i64,
        index: &'static str,
        table: &'static str,
    },
    /// A bookkeeping row's checksum differs from this build's text.
    #[error(
        "schema migration {version} was applied from another text (stored checksum {}, this \
         build {})",
        hex(.stored_checksum),
        hex(.own_checksum)
    )]
    MigrationEdited {
        version: i64,
        stored_checksum: Vec<u8>,
        own_checksum: Vec<u8>,
    },
}

fn joined(names: &[String]) -> String {
    names.join(", ")
}

fn listed(versions: &[i64]) -> String {
    match versions.is_empty() {
        true => "none".to_owned(),
        false => versions
            .iter()
            .map(i64::to_string)
            .collect::<Vec<String>>()
            .join(", "),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
