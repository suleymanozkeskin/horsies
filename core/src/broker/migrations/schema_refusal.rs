//! Schema refusal reasons returned when a database is incompatible with this build.

use super::BASELINE_MIGRATION_VERSION;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::SchemaVersions;

/// The versions of this build's chain, in order.
fn shipped_versions() -> Vec<i64> {
    vec![BASELINE_MIGRATION_VERSION]
}

/// What a schema `perennial` that does not hold this build's chain holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaContent {
    /// No `perennial_migrations` table: the schema is empty or holds objects
    /// that no chain recorded.
    NoChainTable,
    /// `perennial_migrations` holds `versions` (ascending; empty: no row),
    /// which are not this build's chain: no row, a gap, or a version below
    /// this build's newest that this build does not ship.
    OtherVersions { versions: Vec<i64> },
    /// The schema records no client family: `perennial_client_family` holds
    /// no row, or the schema has no such table. The install writes the
    /// family row in the transaction that writes the chain, so no install
    /// of a Perennial build made this schema.
    NoClientFamily,
}

impl std::fmt::Display for SchemaContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoChainTable => write!(f, "it holds no perennial_migrations table"),
            Self::OtherVersions { versions } => write!(
                f,
                "perennial_migrations holds the versions {}; this build ships {}",
                listed(versions),
                listed(&shipped_versions())
            ),
            Self::NoClientFamily => write!(
                f,
                "it records no client family (no perennial_client_family row); an install writes \
                 that row in the transaction that writes the chain"
            ),
        }
    }
}

/// A database whose schema `perennial` this build does not install into, or a
/// PostgreSQL server below the supported floor. The install changes nothing.
/// Not retryable: the same database or server is refused again.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRefusal {
    /// The PostgreSQL server is below the minimum supported version
    /// (`server_version_num` of PostgreSQL 16, 160000). The install read the
    /// server version before writing anything.
    #[error(
        "the PostgreSQL server version {found} is below the minimum supported version \
         {minimum}; Perennial supports PostgreSQL 16 to 18"
    )]
    ServerVersionUnsupported { found: i32, minimum: i32 },
    /// The bookkeeping holds a version above the newest of this build, and
    /// a later migration raised `min_compatible_version` above this build's
    /// version: a build older than `minimum` does not work on the database.
    #[error(
        "database schema version {stored} is newer than this build supports ({own}); the \
         database serves builds of schema version {minimum} and newer"
    )]
    SchemaNewer { stored: i64, own: i64, minimum: i64 },
    /// The schema `perennial` exists, and it does not hold this build's chain:
    /// `content` says what it holds instead.
    #[error(
        "the schema perennial exists and does not hold the migration chain of this build: {content}"
    )]
    NotOwnChain { content: SchemaContent },
    /// Migration `version` raises `min_compatible_version` to `minimum`, and
    /// live workers of an older schema version exist. Nothing changed. Stop
    /// those workers, then install again.
    #[error(
        "schema migration {version} needs schema version {minimum} or newer, and {} live \
         worker(s) run an older schema version: {workers}",
        .workers.total
    )]
    LiveWorkersBelowMinimum {
        stored: i64,
        build: i64,
        version: i64,
        minimum: i64,
        workers: LiveWorkersBelow,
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

impl SchemaRefusal {
    /// The schema versions that the refusal carries as its refusal target:
    /// `Some` for a newer-schema refusal and a blocked-migration refusal,
    /// `None` for any other cause. Pure.
    pub const fn schema_versions(&self) -> Option<SchemaVersions> {
        match self {
            Self::ServerVersionUnsupported { .. } => None,
            Self::SchemaNewer {
                stored,
                own,
                minimum,
            } => Some(SchemaVersions {
                found: *stored,
                build: *own,
                oldest_served: Some(*minimum),
            }),
            Self::LiveWorkersBelowMinimum {
                stored,
                build,
                minimum,
                ..
            } => Some(SchemaVersions {
                found: *stored,
                build: *build,
                oldest_served: Some(*minimum),
            }),
            Self::NotOwnChain { .. } | Self::MigrationEdited { .. } => None,
        }
    }

    /// The API deploy code of the refusal. Pure.
    pub const fn deploy_code(&self) -> DeployCode {
        match self {
            Self::ServerVersionUnsupported { .. } => DeployCode::DatabaseServerVersionUnsupported,
            Self::SchemaNewer { .. } => DeployCode::DatabaseSchemaNewerThanClient,
            Self::LiveWorkersBelowMinimum { .. } => {
                DeployCode::SchemaMigrationBlockedByOlderWorkers
            }
            Self::NotOwnChain { .. } => DeployCode::DatabaseSchemaNotOwnChain,
            Self::MigrationEdited { .. } => DeployCode::DatabaseSchemaVersionDiffersFromClient,
        }
    }
}

/// The live workers of a schema version below the minimum of a migration:
/// the first of them by worker id, and the count of all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveWorkersBelow {
    /// How many live workers are below the minimum.
    pub total: i64,
    /// The first of them, at most [`super::LIVE_WORKERS_NAMED_MAXIMUM`], by worker
    /// id.
    pub named: Vec<LiveWorkerBelow>,
}

/// One live worker of a schema version below a minimum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveWorkerBelow {
    pub worker_id: i32,
    pub hostname: String,
    pub pid: i32,
    /// The schema version of the build that registered the worker.
    pub schema_version: i64,
}

impl std::fmt::Display for LiveWorkersBelow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let named: Vec<String> = self
            .named
            .iter()
            .map(|worker| {
                format!(
                    "worker {} on {} (pid {}, schema version {})",
                    worker.worker_id, worker.hostname, worker.pid, worker.schema_version
                )
            })
            .collect();
        write!(f, "{}", named.join("; "))?;
        match usize::try_from(self.total).is_ok_and(|total| total > self.named.len()) {
            true => write!(f, "; and more"),
            false => Ok(()),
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
