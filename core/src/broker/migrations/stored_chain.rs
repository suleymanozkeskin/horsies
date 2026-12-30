//! The one read of the migration chain that a database stores.
//!
//! The install, the admission of a client and the health report run it, each on its own
//! connection. It never cuts away what the chain rule
//! ([`super::chain::classify_chain`]) needs, for any number of stored migrations:
//!
//! - Up to the newest version that the build ships, it reads the rows, and at most one
//!   more than the build ships ([`ChainReadBounds`]). Versions are unique, so a list with
//!   that many rows holds a version that the build does not ship, and the rows after it
//!   cannot change the answer.
//! - Above that version, it reads the newest version and the highest
//!   `min_compatible_version` of all rows. The rule uses nothing else of them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::schema_refusal::{NewestAboveBuild, StoredVersions};
use crate::broker::core_rows::column;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, TypedStatement};

/// One bookkeeping row of a database: a version whose text committed, and
/// the checksum of that text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredMigration {
    pub(crate) version: i64,
    pub(crate) checksum: Vec<u8>,
    /// The oldest build version that works on a database with this row.
    pub(crate) min_compatible_version: i64,
}

/// The stored chain, as far as one build needs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredChain {
    /// The rows up to the newest version that the build ships, versions ascending; at
    /// most one more than the build ships.
    pub(crate) within_build: Vec<StoredMigration>,
    /// The rows above the newest version that the build ships.
    pub(crate) above_build: RowsAboveBuild,
}

/// What the rows above the newest version of a build say to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowsAboveBuild {
    /// The database stores no version above the newest of the build.
    NoRow,
    /// The newest stored version, and the highest `min_compatible_version` of all rows
    /// above the newest version of the build.
    Rows { newest: i64, highest_minimum: i64 },
}

impl StoredChain {
    /// The versions, for a refusal text or a report.
    pub(crate) fn versions(&self) -> StoredVersions {
        StoredVersions {
            lowest: self.within_build.iter().map(|row| row.version).collect(),
            above_build: match self.above_build {
                RowsAboveBuild::NoRow => NewestAboveBuild::NoVersion,
                RowsAboveBuild::Rows { newest, .. } => NewestAboveBuild::Version(newest),
            },
        }
    }
}

/// The parameters of the read for one build ([`super::chain::ShippedChain::read_bounds`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChainReadBounds {
    /// `$1`: the newest version that the build ships.
    pub(crate) newest_shipped: i64,
    /// `$2`: the most rows up to that version: one more than the build ships.
    pub(crate) rows_within_build: i64,
}

/// The text of the read, with `$family` as its last column. It gives one row or more: a
/// chain with no row up to `$1` gives one row with a NULL `version`.
macro_rules! stored_chain_sql {
    ($family:literal) => {
        concat!(
            "SELECT m.version, m.checksum, m.min_compatible_version,
                    above.newest AS newest_above,
                    above.highest_minimum AS highest_minimum_above",
            $family,
            "
             FROM (SELECT max(version) AS newest,
                          max(min_compatible_version) AS highest_minimum
                   FROM perennial.perennial_migrations
                   WHERE version > $1) above
             LEFT JOIN LATERAL (
                 SELECT version, checksum, min_compatible_version
                 FROM perennial.perennial_migrations
                 WHERE version <= $1
                 ORDER BY version
                 LIMIT $2
             ) m ON TRUE
             ORDER BY m.version"
        )
    };
}

/// The stored chain. Parameters: [`ChainReadBounds`].
pub(crate) static READ_STORED_CHAIN: TypedStatement = TypedStatement::new(
    "read_stored_chain",
    stored_chain_sql!(""),
    &[ParameterType::Int8, ParameterType::Int8],
);

/// [`READ_STORED_CHAIN`] with the recorded client family in the column `family` (NULL: no
/// family row), for a schema that has the table `perennial_client_family`.
pub(crate) static READ_STORED_CHAIN_WITH_FAMILY: TypedStatement = TypedStatement::new(
    "read_stored_chain_with_family",
    stored_chain_sql!(
        ",
                    (SELECT f.family FROM perennial.perennial_client_family f) AS family"
    ),
    &[ParameterType::Int8, ParameterType::Int8],
);

/// The chain of the `rows` that `statement` gave: [`READ_STORED_CHAIN`] or
/// [`READ_STORED_CHAIN_WITH_FAMILY`].
///
/// Errors: a column that does not decode, or rows that the statement cannot give (no row,
/// or only one of the two maxima).
pub(crate) fn stored_chain_of(
    rows: &[Row],
    statement: &TypedStatement,
) -> Result<StoredChain, RowDecodeError> {
    let Some(first) = rows.first() else {
        return Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: "it gave no row, and it gives one row for an empty chain too".to_owned(),
        });
    };
    let above_build = rows_above_build_of(first, statement)?;
    let mut within_build = Vec::with_capacity(rows.len());
    for row in rows {
        let version: Option<i64> = column(row, statement, "version")?;
        if let Some(version) = version {
            within_build.push(StoredMigration {
                version,
                checksum: column(row, statement, "checksum")?,
                min_compatible_version: column(row, statement, "min_compatible_version")?,
            });
        }
    }
    Ok(StoredChain {
        within_build,
        above_build,
    })
}

/// The two maxima, which every row of the read holds.
fn rows_above_build_of(
    row: &Row,
    statement: &TypedStatement,
) -> Result<RowsAboveBuild, RowDecodeError> {
    let newest: Option<i64> = column(row, statement, "newest_above")?;
    let highest_minimum: Option<i64> = column(row, statement, "highest_minimum_above")?;
    match (newest, highest_minimum) {
        (None, None) => Ok(RowsAboveBuild::NoRow),
        (Some(newest), Some(highest_minimum)) => Ok(RowsAboveBuild::Rows {
            newest,
            highest_minimum,
        }),
        (Some(_), None) | (None, Some(_)) => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!(
                "the newest version above the build is {newest:?} and the highest minimum is \
                 {highest_minimum:?}; both or none exist"
            ),
        }),
    }
}

/// What the read gives a build that ships `shipped` on a database that stores `rows`
/// (versions ascending), for the tests of the rule.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn stored_chain_in_test(
    rows: &[StoredMigration],
    shipped: &super::chain::ShippedChain,
) -> StoredChain {
    let bounds = shipped.read_bounds();
    let (within, above): (Vec<StoredMigration>, Vec<StoredMigration>) = rows
        .iter()
        .cloned()
        .partition(|row| row.version <= bounds.newest_shipped);
    let most_rows = usize::try_from(bounds.rows_within_build).expect("a small count");
    let newest = above.iter().map(|row| row.version).max();
    let highest_minimum = above.iter().map(|row| row.min_compatible_version).max();
    StoredChain {
        within_build: within.into_iter().take(most_rows).collect(),
        above_build: match newest.zip(highest_minimum) {
            None => RowsAboveBuild::NoRow,
            Some((newest, highest_minimum)) => RowsAboveBuild::Rows {
                newest,
                highest_minimum,
            },
        },
    }
}

/// Stores the versions after the newest stored one up to `newest`: each admits every
/// build, and the last one has the minimum `last_minimum`.
#[cfg(any(test, feature = "test-support"))]
pub(crate) async fn store_versions_up_to(
    client: &tokio_postgres::Client,
    newest: i64,
    last_minimum: i64,
) {
    client
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             SELECT version, 'a version of the test', now(), '\\x00'::bytea, 0, \
                    CASE WHEN version = $1 THEN $2::bigint ELSE 1 END \
             FROM generate_series( \
                 (SELECT max(version) + 1 FROM perennial.perennial_migrations), $1::bigint \
             ) AS version",
            &[&newest, &last_minimum],
        )
        .await
        .expect("store the versions");
}
