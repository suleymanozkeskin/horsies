//! Schema refusal reasons returned when a database is incompatible with this build.

use super::BASELINE_MIGRATION_VERSION;
use crate::catalog::DeployCode;

/// The versions of this build's chain, in order.
fn shipped_versions() -> Vec<i64> {
    vec![BASELINE_MIGRATION_VERSION]
}

/// What a schema `horsies` that does not hold this build's chain holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaContent {
    /// No `horsies_migrations` table: the schema is empty or holds objects
    /// that no chain recorded.
    NoChainTable,
    /// `horsies_migrations` holds `versions` (ascending; empty: no row),
    /// which are not this build's chain: no row, a gap, or a version below
    /// this build's newest that this build does not ship.
    OtherVersions { versions: Vec<i64> },
}

impl std::fmt::Display for SchemaContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoChainTable => write!(f, "it holds no horsies_migrations table"),
            Self::OtherVersions { versions } => write!(
                f,
                "horsies_migrations holds the versions {}; this build ships {}",
                listed(versions),
                listed(&shipped_versions())
            ),
        }
    }
}

/// A database whose schema `horsies` this build does not install into. The
/// install changes nothing. Not retryable: the same database is refused
/// again.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRefusal {
    /// The bookkeeping holds a version above the newest of this build: a
    /// later build applied a later version of the chain.
    #[error("database schema version {stored} is newer than this build supports ({own})")]
    SchemaNewer { stored: i64, own: i64 },
    /// The schema `horsies` exists, and it does not hold this build's chain:
    /// `content` says what it holds instead.
    #[error(
        "the schema horsies exists and does not hold the migration chain of this build: {content}"
    )]
    NotOwnChain { content: SchemaContent },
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

impl SchemaRefusal {
    /// The API deploy code of the refusal. `None` for the edited version
    /// and the failed row: the API has no deploy code for them. Pure.
    pub const fn deploy_code(&self) -> Option<DeployCode> {
        match self {
            Self::SchemaNewer { .. } => Some(DeployCode::DatabaseSchemaNewerThanClient),
            Self::NotOwnChain { .. } => Some(DeployCode::DatabaseSchemaNotOwnChain),
            Self::MigrationIncomplete { .. } | Self::MigrationEdited { .. } => None,
        }
    }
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
