//! The one rule that compares the migration chain stored in a database with
//! the chain that a build ships.
//!
//! The install ([`super::install_schema_on`]), the admission of an app
//! ([`crate::broker::client_family::admit_family_on`]), the web schema read
//! ([`perennial_core::web`]), the health check of the schema
//! ([`crate::broker::ops::health`]) and the run-time reads of a worker, an
//! app and the web all read the stored chain through this module, so the
//! places cannot disagree on what "older", "newer" or "edited" means.
//!
//! # The oldest-served version
//!
//! Each migration row records `min_compatible_version`: the oldest build
//! version that still works on a database that holds the row. A build of
//! version `own` admits a database as follows:
//!
//! - the stored rows up to version `own` equal the shipped chain, versions
//!   and checksums;
//! - each stored row above `own` has `min_compatible_version <= own`: the
//!   newer database is [`ChainState::CompatibleNewer`] and the build runs on
//!   it;
//! - a stored row above `own` with `min_compatible_version > own` refuses
//!   the build ([`ChainRefusal::Newer`], with the highest minimum).
//!
//! # Written codes
//!
//! A newer build never writes a code that an admitted older build cannot
//! read: a code that an older build does not know is a breaking change, and
//! the migration that ships it raises `min_compatible_version` to its own
//! version. The stored-code enums of the core are pinned against the chain
//! (see the `written_codes` test of this module): a new variant fails the
//! pin until the pin states the chain's minimum that goes with it.
//!
//! A new stored form, for example a new codec header byte, ships with a
//! migration too. A worker ends a task run whose stored form it does not know,
//! unless the database holds a version above its own
//! (`perennial_count_failed_begin`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::schema_refusal::SchemaContent;
use super::stored_chain::{ChainReadBounds, RowsAboveBuild, StoredChain};

/// One migration that a build ships: its version, the checksum of its text
/// and the oldest build version that works after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShippedMigration {
    pub version: i64,
    pub checksum: Vec<u8>,
    /// Written to `perennial_migrations.min_compatible_version`: at least `1`
    /// and at most `version`.
    pub min_compatible_version: i64,
}

/// The chain that a build ships: one or more migrations, versions ascending.
/// Only [`ShippedChain::single`] and [`ShippedChain::then`] build one, so a
/// chain is never empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShippedChain {
    first: ShippedMigration,
    later: Vec<ShippedMigration>,
}

impl ShippedChain {
    /// The chain of one migration.
    pub fn single(first: ShippedMigration) -> ShippedChain {
        ShippedChain {
            first,
            later: Vec::new(),
        }
    }

    /// The chain with `next` after its last migration.
    ///
    /// # Panics
    ///
    /// When the version of `next` is not above the last version: a build
    /// ships its versions in order.
    pub fn then(mut self, next: ShippedMigration) -> ShippedChain {
        assert!(
            next.version > self.newest().version,
            "a shipped chain has ascending versions"
        );
        self.later.push(next);
        self
    }

    /// The migrations in order.
    pub(crate) fn migrations(&self) -> impl Iterator<Item = &ShippedMigration> {
        std::iter::once(&self.first).chain(self.later.iter())
    }

    /// The newest migration of the chain.
    pub fn newest(&self) -> &ShippedMigration {
        self.later.last().unwrap_or(&self.first)
    }

    /// The highest `min_compatible_version` of the shipped migrations: the
    /// oldest build version that works on a database that holds the whole
    /// chain.
    pub(crate) fn highest_minimum(&self) -> i64 {
        self.migrations()
            .map(|migration| migration.min_compatible_version)
            .max()
            .unwrap_or(self.first.min_compatible_version)
    }

    /// The versions of the migrations, ascending.
    pub fn versions(&self) -> Vec<i64> {
        self.migrations()
            .map(|migration| migration.version)
            .collect()
    }

    /// The number of migrations.
    fn len(&self) -> usize {
        1 + self.later.len()
    }

    /// What a read of a stored chain takes for this build.
    pub(crate) fn read_bounds(&self) -> ChainReadBounds {
        ChainReadBounds {
            newest_shipped: self.newest().version,
            rows_within_build: i64::try_from(self.len() + 1).unwrap_or(i64::MAX),
        }
    }
}

/// Whether a build of schema version `own` works on a database whose highest
/// `min_compatible_version` is `minimum`. The one comparison of the rule: the
/// classification of a stored chain and the run-time reads of a worker, an
/// app and the web all use it. Pure.
pub(crate) const fn minimum_admits_build(minimum: i64, own: i64) -> bool {
    minimum <= own
}

/// Why a stored chain is not the chain of a build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChainRefusal {
    /// The stored chain is a prefix of the shipped chain: an install of this
    /// build can migrate it; an app cannot use it.
    Older { stored: i64, own: i64 },
    /// The stored chain holds a version above the newest shipped version, and
    /// a row above it has `min_compatible_version` above `own`: `minimum` is
    /// the highest such minimum, the oldest build version that the database
    /// serves.
    Newer { stored: i64, own: i64, minimum: i64 },
    /// A stored row's checksum differs from the shipped text of its version.
    Edited {
        version: i64,
        stored_checksum: Vec<u8>,
        own_checksum: Vec<u8>,
    },
    /// The oldest stored version, `stored`, is below the first version that
    /// this build ships: an older release installed the schema, and no
    /// migration of this build, whose newest version is `own`, starts there.
    BeforeBaseline { stored: i64, own: i64 },
    /// The stored chain is not a prefix of the shipped chain.
    NotOwnChain { content: SchemaContent },
}

/// How a stored chain compares with the shipped chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChainState {
    /// The stored chain equals the shipped chain.
    Current,
    /// The stored chain holds the shipped chain and newer rows, and every
    /// newer row admits this build (`min_compatible_version <= own`). The
    /// build runs; an install takes no migration action. `stored` is the
    /// newest stored version.
    CompatibleNewer { stored: i64 },
    /// The stored chain is not the shipped chain.
    Refused(ChainRefusal),
}

/// The state of the `stored` chain against the `shipped` chain. `stored` is the read for
/// `shipped` ([`super::stored_chain`]). The checks run in this order:
///
/// 1. a stored version from 1 to below the first shipped version:
///    `BeforeBaseline` with the lowest stored version;
/// 2. the stored rows up to the newest shipped version (the prefix) are not
///    the first versions of the shipped chain (a gap, or a version that the
///    build does not ship): `NotOwnChain`;
/// 3. a prefix checksum that differs from the shipped checksum of its
///    version: `Edited` with the lowest such version;
/// 4. no stored row at all: `NotOwnChain` with no version;
/// 5. no row above the newest shipped version: fewer stored rows than
///    shipped migrations is `Older`; otherwise `Current`;
/// 6. rows above the newest shipped version, and the prefix is not the whole
///    shipped chain (a shipped version is missing below them): `NotOwnChain`;
/// 7. rows above the newest shipped version: `CompatibleNewer` when the
///    highest `min_compatible_version` of those rows is at most the newest
///    shipped version, else `Newer` with that minimum.
///
/// Pure.
pub(crate) fn classify_chain(stored: &StoredChain, shipped: &ShippedChain) -> ChainState {
    let own = shipped.newest().version;
    let prefix = &stored.within_build;
    if let Some(oldest) = prefix.first() {
        if (1..shipped.first.version).contains(&oldest.version) {
            return ChainState::Refused(ChainRefusal::BeforeBaseline {
                stored: oldest.version,
                own,
            });
        }
    }
    let matching = prefix
        .iter()
        .zip(shipped.migrations())
        .filter(|(row, ship)| row.version == ship.version)
        .count();
    if matching != prefix.len() {
        return not_own_chain(stored);
    }
    let edited = prefix
        .iter()
        .zip(shipped.migrations())
        .find(|(row, ship)| row.checksum != ship.checksum);
    if let Some((row, ship)) = edited {
        return ChainState::Refused(ChainRefusal::Edited {
            version: row.version,
            stored_checksum: row.checksum.clone(),
            own_checksum: ship.checksum.clone(),
        });
    }
    let whole_prefix = prefix.len() == shipped.len();
    match (stored.above_build, prefix.last(), whole_prefix) {
        (RowsAboveBuild::NoRow, None, _) | (RowsAboveBuild::Rows { .. }, _, false) => {
            not_own_chain(stored)
        }
        (RowsAboveBuild::NoRow, Some(_), true) => ChainState::Current,
        (RowsAboveBuild::NoRow, Some(newest), false) => ChainState::Refused(ChainRefusal::Older {
            stored: newest.version,
            own,
        }),
        (
            RowsAboveBuild::Rows {
                newest,
                highest_minimum,
            },
            _,
            true,
        ) => match minimum_admits_build(highest_minimum, own) {
            true => ChainState::CompatibleNewer { stored: newest },
            false => ChainState::Refused(ChainRefusal::Newer {
                stored: newest,
                own,
                minimum: highest_minimum,
            }),
        },
    }
}

/// `NotOwnChain` with the versions that the read gave. Pure.
fn not_own_chain(stored: &StoredChain) -> ChainState {
    ChainState::Refused(ChainRefusal::NotOwnChain {
        content: SchemaContent::OtherVersions {
            versions: stored.versions(),
        },
    })
}

#[cfg(test)]
mod tests;
