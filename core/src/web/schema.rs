//! Read-only schema compatibility probing for monitoring actions.

use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};

use crate::broker::core_rows::{column, one_row};
use crate::broker::migrations::{
    later_migrations_admission, rows_beside_the_embedded_chain, ChainBesideLaterRows,
    LaterMigrationsAdmission, CATALOG_ROW_LIMIT, READ_CHAIN_ROWS_AND_LATER_FAILURES,
};
use crate::broker::release_line::RELEASE_LINE;
use crate::broker::{expected_schema_version, BrokerError, PostgresBroker, MIGRATIONS_TABLE};
use crate::db::{ParameterType, TypedStatement, WorkDeadline};
use crate::web::line::{web_line_verdict, WebLineVerdict};

/// Whether the migration ledger (`$1`) and the 0.x Python bookkeeping table
/// exist.
static SCHEMA_TABLES: TypedStatement = TypedStatement::new(
    "web_schema_tables",
    "SELECT to_regclass($1) IS NOT NULL AS migrations_table,
            to_regclass('horsies_schema_version') IS NOT NULL AS schema_version_table",
    &[ParameterType::Text],
);

static STORED_VERSION_SQL: LazyLock<String> = LazyLock::new(|| {
    format!("SELECT COALESCE(max(version), 0) AS version FROM {MIGRATIONS_TABLE} WHERE success")
});

/// The highest successful version of the migration ledger.
static STORED_VERSION: LazyLock<TypedStatement> = LazyLock::new(|| {
    TypedStatement::new(
        "web_schema_stored_version",
        STORED_VERSION_SQL.as_str(),
        &[],
    )
});

pub const SCHEMA_TTL: Duration = Duration::from_secs(60);

/// How long the probe keeps a read that failed (the whole read, or its
/// release line read) before it reads again. Requests within it answer from
/// the kept verdict at once, so a request waits for at most one probe read,
/// whose statements share one caller deadline: within `P` + `E` while the
/// database does not answer.
pub const PROBE_FAILURE_HOLD: Duration = Duration::from_secs(5);
pub const SCHEMA_INCOMPATIBLE: &str = "SCHEMA_INCOMPATIBLE";
pub const SCHEMA_UNKNOWN: &str = "SCHEMA_UNKNOWN";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SchemaState {
    /// The database holds the schema of this build: the stored version is
    /// the version this build expects, or the database holds this build's
    /// chain followed by later migrations of this build's release line (the
    /// stored line is this build's line and does not migrate, and no later
    /// migration is recorded as failed). The status reports the stored
    /// version.
    Match,
    /// The stored version differs from the version this build expects, and
    /// the database is not this build's chain with later migrations of its
    /// line.
    Mismatch,
    Absent,
    /// A horsies 0.x schema: `horsies_schema_version` without
    /// `horsies_migrations` (Python 0.x), or a highest successful version
    /// below the baseline's (horsies-rust 0.x, whose versions end at 65).
    /// This build neither reads nor upgrades it.
    ZeroX,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaStatus {
    pub state: SchemaState,
    pub version: Option<i64>,
    pub expected_version: i64,
}

impl SchemaStatus {
    pub const fn compatible(self) -> bool {
        matches!(self.state, SchemaState::Match)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaIncompatible {
    pub status: SchemaStatus,
    pub code: &'static str,
    pub detail: String,
}

impl SchemaIncompatible {
    pub fn from_status(status: SchemaStatus) -> Self {
        let (code, detail) = match status.state {
            SchemaState::Unknown => (
                SCHEMA_UNKNOWN,
                "Cannot reach the database to determine its schema state, so actions are unavailable."
                    .to_owned(),
            ),
            SchemaState::Absent => (
                SCHEMA_INCOMPATIBLE,
                "This database has no horsies schema, so actions are unavailable. Start a horsies app or worker to initialize it; the monitoring tool never modifies the database schema."
                    .to_owned(),
            ),
            SchemaState::ZeroX => (
                SCHEMA_INCOMPATIBLE,
                "This database holds a horsies 0.x schema, so actions are unavailable. This build does not read or upgrade a 0.x database: drain it and point the fleet at a new database."
                    .to_owned(),
            ),
            SchemaState::Mismatch => (
                SCHEMA_INCOMPATIBLE,
                format!(
                    "Database schema is v{}; this build expects v{}. Actions are disabled until the versions match.",
                    status.version.unwrap_or_default(),
                    status.expected_version,
                ),
            ),
            SchemaState::Match => (SCHEMA_INCOMPATIBLE, String::new()),
        };
        Self {
            status,
            code,
            detail,
        }
    }
}

/// One probe read: the schema verdict and, for a schema that matches, the
/// release line verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProbeReading {
    pub status: SchemaStatus,
    /// [`WebLineVerdict::Unread`] when the schema does not match (the schema
    /// gate refuses first) or the line read failed.
    pub line: WebLineVerdict,
}

impl ProbeReading {
    /// The reading of a probe that has not read: the schema is unknown.
    fn unknown(expected_version: i64) -> Self {
        Self {
            status: SchemaStatus {
                state: SchemaState::Unknown,
                version: None,
                expected_version,
            },
            line: WebLineVerdict::Unread,
        }
    }

    /// Whether the reading is complete: a schema that does not match needs
    /// no line, and a matching schema has a line verdict.
    fn complete(&self) -> bool {
        match (self.status.state, self.line) {
            (SchemaState::Match, WebLineVerdict::Unread) => false,
            (SchemaState::Match, WebLineVerdict::Admitted | WebLineVerdict::Incompatible(_))
            | (
                SchemaState::Mismatch
                | SchemaState::Absent
                | SchemaState::ZeroX
                | SchemaState::Unknown,
                _,
            ) => true,
        }
    }
}

#[async_trait]
pub(crate) trait SchemaReader: Send + Sync {
    async fn read(&self, expected_version: i64) -> Result<ProbeReading, BrokerError>;
}

struct BrokerSchemaReader {
    broker: Arc<PostgresBroker>,
}

#[async_trait]
impl SchemaReader for BrokerSchemaReader {
    /// The schema and, for a matching schema, the release line, under one
    /// caller deadline. A failed line read leaves the line unread (logged),
    /// except for a version above the expected one, whose verdict needs the
    /// line ([`BrokerSchemaReader::read_above_expected`]).
    async fn read(&self, expected_version: i64) -> Result<ProbeReading, BrokerError> {
        let deadline = self.broker.main_caller_deadline()?;
        let status = match self.read_stored(expected_version, deadline).await? {
            StoredSchema::Classified(status) => status,
            StoredSchema::AboveExpected { stored } => {
                return self
                    .read_above_expected(stored, expected_version, deadline)
                    .await;
            }
        };
        let line = match status.state {
            SchemaState::Match => match self.broker.read_release_line_within(deadline).await {
                Ok(reading) => web_line_verdict(reading, RELEASE_LINE),
                Err(error) => {
                    tracing::warn!(error = %error, "Release line probe failed: {error}");
                    WebLineVerdict::Unread
                }
            },
            SchemaState::Mismatch
            | SchemaState::Absent
            | SchemaState::ZeroX
            | SchemaState::Unknown => WebLineVerdict::Unread,
        };
        Ok(ProbeReading { status, line })
    }
}

impl BrokerSchemaReader {
    /// The stored schema, before `deadline`.
    async fn read_stored(
        &self,
        expected_version: i64,
        deadline: WorkDeadline,
    ) -> Result<StoredSchema, BrokerError> {
        let rows = self
            .broker
            .query_main_within(
                &SCHEMA_TABLES.bind().value(&MIGRATIONS_TABLE).finish(),
                deadline,
            )
            .await?;
        let row = one_row(rows, &SCHEMA_TABLES)?;
        let migrations_table: bool = column(&row, &SCHEMA_TABLES, "migrations_table")?;
        let schema_version_table: bool = column(&row, &SCHEMA_TABLES, "schema_version_table")?;
        if !migrations_table {
            return Ok(StoredSchema::Classified(classify_without_migrations(
                schema_version_table,
                expected_version,
            )));
        }

        let statement: &TypedStatement = &STORED_VERSION;
        let rows = self
            .broker
            .query_main_within(&statement.bind().finish(), deadline)
            .await?;
        let row = one_row(rows, statement)?;
        let stored: i64 = column(&row, statement, "version")?;
        Ok(classify_stored_version(stored, expected_version))
    }

    /// The reading of a database whose stored version, `stored`, is above
    /// `expected_version`, before `deadline`: the decision of the schema
    /// install ([`crate::broker::migrations`]). One read of the stored
    /// release line; when it is this build's line and does not migrate, one
    /// read of the bookkeeping rows at or below `expected_version` and of
    /// the failed rows above it. When the rows at or below it are exactly
    /// this build's chain and no row above it is recorded as failed, the
    /// later versions are migrations of a later build of this build's line:
    /// [`SchemaState::Match`], with the line verdict of the same read. Every
    /// other case is [`SchemaState::Mismatch`], with the line unread.
    ///
    /// Errors: the broker errors of a failed read. A failed line read is an
    /// error here, not an unread line: the schema verdict needs it.
    async fn read_above_expected(
        &self,
        stored: i64,
        expected_version: i64,
        deadline: WorkDeadline,
    ) -> Result<ProbeReading, BrokerError> {
        let status = |state: SchemaState| SchemaStatus {
            state,
            version: Some(stored),
            expected_version,
        };
        let mismatch = ProbeReading {
            status: status(SchemaState::Mismatch),
            line: WebLineVerdict::Unread,
        };
        let reading = self.broker.read_release_line_within(deadline).await?;
        match later_migrations_admission(reading, RELEASE_LINE) {
            LaterMigrationsAdmission::OwnLine => {}
            LaterMigrationsAdmission::NotAdmitted => return Ok(mismatch),
        }
        let limit = CATALOG_ROW_LIMIT;
        let rows = self
            .broker
            .query_main_within(
                &READ_CHAIN_ROWS_AND_LATER_FAILURES
                    .bind()
                    .value(&expected_version)
                    .value(&limit)
                    .finish(),
                deadline,
            )
            .await?;
        match rows_beside_the_embedded_chain(&rows)? {
            ChainBesideLaterRows::ChainWithNoFailedLater => Ok(ProbeReading {
                status: status(SchemaState::Match),
                line: web_line_verdict(reading, RELEASE_LINE),
            }),
            ChainBesideLaterRows::NotTheChain
            | ChainBesideLaterRows::LaterMigrationFailed { .. } => Ok(mismatch),
        }
    }
}

/// What the stored version alone says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredSchema {
    /// The verdict needs no other fact.
    Classified(SchemaStatus),
    /// The stored version is above the expected one: the stored release
    /// line and the rows of this build's versions decide it
    /// ([`BrokerSchemaReader::read_above_expected`]).
    AboveExpected { stored: i64 },
}

/// The verdict for a database without `horsies_migrations` (Python
/// `classify_without_migrations`, `clients/python/horsies/web/schema.py`):
/// `horsies_schema_version` is the bookkeeping of horsies 0.x Python, so with
/// it the database holds a 0.x schema; without it the database has no
/// horsies schema. The 0.x version is not read.
fn classify_without_migrations(schema_version_table: bool, expected_version: i64) -> SchemaStatus {
    SchemaStatus {
        state: match schema_version_table {
            true => SchemaState::ZeroX,
            false => SchemaState::Absent,
        },
        version: None,
        expected_version,
    }
}

/// The verdict for the highest successful version in `horsies_migrations`
/// (Python `classify_stored_version`): 0 is no schema; a version below the
/// baseline's is horsies-rust 0.x bookkeeping, because the first version of
/// this schema line is the baseline; the expected version matches; a
/// version below it differs; a version above it is decided by the stored
/// release line ([`StoredSchema::AboveExpected`]).
fn classify_stored_version(stored: i64, expected_version: i64) -> StoredSchema {
    let state = match stored {
        0 => {
            return StoredSchema::Classified(SchemaStatus {
                state: SchemaState::Absent,
                version: None,
                expected_version,
            })
        }
        _ if stored < crate::broker::migrations::BASELINE_MIGRATION_VERSION => SchemaState::ZeroX,
        _ if stored == expected_version => SchemaState::Match,
        _ if stored > expected_version => return StoredSchema::AboveExpected { stored },
        _ => SchemaState::Mismatch,
    };
    StoredSchema::Classified(SchemaStatus {
        state,
        version: Some(stored),
        expected_version,
    })
}

#[derive(Debug, Clone, Copy)]
struct CachedReading {
    reading: ProbeReading,
    expires_at: Instant,
}

pub struct SchemaProbe {
    reader: Arc<dyn SchemaReader>,
    expected_version: i64,
    ttl: Duration,
    failure_hold: Duration,
    cached: RwLock<Option<CachedReading>>,
    refresh: Mutex<()>,
}

impl SchemaProbe {
    pub fn new(broker: Arc<PostgresBroker>) -> Self {
        Self::with_reader(
            Arc::new(BrokerSchemaReader { broker }),
            expected_schema_version(),
            SCHEMA_TTL,
            PROBE_FAILURE_HOLD,
        )
    }

    pub(crate) fn with_reader(
        reader: Arc<dyn SchemaReader>,
        expected_version: i64,
        ttl: Duration,
        failure_hold: Duration,
    ) -> Self {
        Self {
            reader,
            expected_version,
            ttl,
            failure_hold,
            cached: RwLock::new(None),
            refresh: Mutex::new(()),
        }
    }

    /// The schema verdict ([`Self::reading`]).
    pub async fn status(&self) -> SchemaStatus {
        self.reading().await.status
    }

    /// The schema and release line verdict: the kept reading while it is
    /// fresh, else one probe read. A complete reading is kept for the TTL;
    /// a failed read, or a reading whose line read failed, for
    /// [`PROBE_FAILURE_HOLD`]. A failed read keeps the last reading, or the
    /// unknown reading when none succeeded.
    pub(crate) async fn reading(&self) -> ProbeReading {
        if let Some(fresh) = self.fresh(Instant::now()).await {
            return fresh;
        }
        let _refresh = self.refresh.lock().await;
        let now = Instant::now();
        if let Some(fresh) = self.fresh(now).await {
            return fresh;
        }
        let (reading, keep_for) = match self.reader.read(self.expected_version).await {
            Ok(reading) => {
                let keep_for = match reading.complete() {
                    true => self.ttl,
                    false => self.failure_hold,
                };
                (reading, keep_for)
            }
            Err(error) => {
                tracing::warn!(error = %error, "Schema version probe failed: {error}");
                let kept = self
                    .cached
                    .read()
                    .await
                    .map_or(ProbeReading::unknown(self.expected_version), |cached| {
                        cached.reading
                    });
                (kept, self.failure_hold)
            }
        };
        *self.cached.write().await = Some(CachedReading {
            reading,
            expires_at: now + keep_for,
        });
        reading
    }

    /// The kept reading when it is fresh at `now`.
    async fn fresh(&self, now: Instant) -> Option<ProbeReading> {
        self.cached
            .read()
            .await
            .filter(|cached| now < cached.expires_at)
            .map(|cached| cached.reading)
    }
}

#[cfg(test)]
mod classify_tests {
    use super::*;

    const EXPECTED: i64 = crate::broker::migrations::BASELINE_MIGRATION_VERSION;

    /// Python `test_web_schema_probe.py`: `horsies_schema_version` without
    /// `horsies_migrations` is a 0.x Python schema; neither table is no schema.
    #[test]
    fn a_database_without_the_ledger_is_zero_x_or_absent() {
        assert_eq!(
            classify_without_migrations(true, EXPECTED).state,
            SchemaState::ZeroX
        );
        assert_eq!(
            classify_without_migrations(false, EXPECTED).state,
            SchemaState::Absent
        );
        assert_eq!(classify_without_migrations(true, EXPECTED).version, None);
    }

    /// The status of `stored` against `expected` when the stored version
    /// alone decides it.
    fn classified(stored: i64, expected: i64) -> SchemaStatus {
        match classify_stored_version(stored, expected) {
            StoredSchema::Classified(status) => status,
            StoredSchema::AboveExpected { .. } => {
                panic!("version {stored} against {expected} is above the expected one")
            }
        }
    }

    /// A version below the baseline is horsies-rust 0.x bookkeeping; a
    /// version below the expected one differs; a version above it is
    /// decided by the stored release line.
    #[test]
    fn the_stored_version_decides_the_state() {
        assert_eq!(classified(0, EXPECTED).state, SchemaState::Absent);
        assert_eq!(classified(0, EXPECTED).version, None);
        for rust_zero_x in [1, 65, EXPECTED - 1] {
            let status = classified(rust_zero_x, EXPECTED);
            assert_eq!(status.state, SchemaState::ZeroX, "{rust_zero_x}");
            assert_eq!(status.version, Some(rust_zero_x));
        }
        assert_eq!(classified(EXPECTED, EXPECTED).state, SchemaState::Match);
        let older = classified(EXPECTED, EXPECTED + 1);
        assert_eq!(older.state, SchemaState::Mismatch);
        assert_eq!(older.version, Some(EXPECTED));
        assert_eq!(
            classify_stored_version(EXPECTED + 1, EXPECTED),
            StoredSchema::AboveExpected {
                stored: EXPECTED + 1
            }
        );
    }

    #[test]
    fn a_zero_x_database_disables_actions_with_python_s_detail() {
        let refused = SchemaIncompatible::from_status(classify_without_migrations(true, EXPECTED));

        assert_eq!(refused.code, SCHEMA_INCOMPATIBLE);
        assert!(
            refused.detail.contains("horsies 0.x schema"),
            "{}",
            refused.detail
        );
        assert_eq!(
            serde_json::to_string(&SchemaState::ZeroX).unwrap(),
            "\"ZERO_X\""
        );
    }
}
