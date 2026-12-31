//! Schema refusal reasons returned when a database is incompatible with this build.

use super::shipped_chain;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::SchemaVersions;

/// The versions of a stored chain, as one build reads them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredVersions {
    /// The lowest stored versions up to the newest that the build ships, ascending: at
    /// most one more than the build ships.
    pub lowest: Vec<i64>,
    /// The newest stored version above the newest that the build ships.
    pub above_build: NewestAboveBuild,
}

/// Whether a stored chain goes above the newest version that a build ships.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewestAboveBuild {
    /// It does not.
    NoVersion,
    /// It goes up to this version.
    Version(i64),
}

impl std::fmt::Display for StoredVersions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.lowest.is_empty(), self.above_build) {
            (true, NewestAboveBuild::NoVersion) => write!(f, "no version"),
            (true, NewestAboveBuild::Version(newest)) => write!(f, "the newest version {newest}"),
            (false, NewestAboveBuild::NoVersion) => {
                write!(f, "the lowest versions {}", listed(&self.lowest))
            }
            (false, NewestAboveBuild::Version(newest)) => write!(
                f,
                "the lowest versions {} and the newest version {newest}",
                listed(&self.lowest)
            ),
        }
    }
}

/// What a schema `perennial` that does not hold this build's chain holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaContent {
    /// No `perennial_migrations` table: the schema is empty or holds objects
    /// that no chain recorded.
    NoChainTable,
    /// `perennial_migrations` holds `versions`, which are not this build's
    /// chain: no row, a gap, or a version below this build's newest that
    /// this build does not ship.
    OtherVersions { versions: StoredVersions },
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
                "perennial_migrations holds {versions}; this build ships {}",
                listed(&shipped_chain().versions())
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
    /// An older release installed the schema `perennial`: its oldest version,
    /// `stored`, is below the first version that this build ships, so no
    /// migration of this build starts there.
    #[error(
        "an older release installed the schema perennial of this database (schema version \
         {stored}), and this release (schema version {own}) cannot upgrade it. Nothing changed"
    )]
    NoUpgradePath { stored: i64, own: i64 },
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
    /// `Some` for a refusal by the version of the schema or of a live worker,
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
            Self::NoUpgradePath { stored, own } => Some(SchemaVersions {
                found: *stored,
                build: *own,
                oldest_served: None,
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
            Self::NoUpgradePath { .. } => DeployCode::DatabaseSchemaHasNoUpgradePath,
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
