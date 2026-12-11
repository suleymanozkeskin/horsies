//! Schema refusal reasons returned when a database is incompatible with this build.

use super::BASELINE_MIGRATION_VERSION;

/// The versions of this build's chain, in order.
fn shipped_versions() -> Vec<i64> {
    vec![BASELINE_MIGRATION_VERSION]
}

/// A database whose bookkeeping this build does not install into. The
/// install changes nothing. Not retryable: the same database is refused
/// again.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRefusal {
    /// The bookkeeping holds a version above the newest of this build: a
    /// later build applied a later version of the chain.
    #[error("database schema version {stored} is newer than this build supports ({own})")]
    SchemaNewer { stored: i64, own: i64 },
    /// The bookkeeping is not this build's chain: it has no baseline row, a
    /// gap, or a version below this build's newest that this build does not
    /// ship.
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
