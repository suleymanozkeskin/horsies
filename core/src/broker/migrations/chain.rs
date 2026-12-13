//! The one rule that compares the migration chain stored in a database with
//! the chain that a build ships.
//!
//! The install ([`super::install_schema_on`]), the admission of an app
//! ([`crate::broker::client_family::admit_family_on`]) and the web schema read
//! ([`crate::web`]) all read the stored chain through this module, so the
//! three places cannot disagree on what "older", "newer" or "edited" means.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::schema_refusal::SchemaContent;
use std::cmp::Ordering;

/// One bookkeeping row of a database: a version whose text committed, and
/// the checksum of that text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredMigration {
    pub(crate) version: i64,
    pub(crate) checksum: Vec<u8>,
}

/// One migration that a build ships: its version and the checksum of its
/// text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShippedMigration {
    pub(crate) version: i64,
    pub(crate) checksum: Vec<u8>,
}

/// The chain that a build ships: one or more migrations, versions ascending.
/// Only [`ShippedChain::single`] and [`ShippedChain::then`] build one, so a
/// chain is never empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShippedChain {
    first: ShippedMigration,
    later: Vec<ShippedMigration>,
}

impl ShippedChain {
    /// The chain of one migration.
    pub(crate) fn single(first: ShippedMigration) -> ShippedChain {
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
    #[cfg(test)]
    pub(crate) fn then(mut self, next: ShippedMigration) -> ShippedChain {
        assert!(
            next.version > self.newest().version,
            "a shipped chain has ascending versions"
        );
        self.later.push(next);
        self
    }

    /// The migrations in order.
    fn migrations(&self) -> impl Iterator<Item = &ShippedMigration> {
        std::iter::once(&self.first).chain(self.later.iter())
    }

    /// The newest migration of the chain.
    pub(crate) fn newest(&self) -> &ShippedMigration {
        self.later.last().unwrap_or(&self.first)
    }

    /// The number of migrations.
    fn len(&self) -> usize {
        1 + self.later.len()
    }
}

/// Where the newest stored version stands against the newest shipped
/// version. The only place that compares two chain versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChainPosition {
    /// The bookkeeping holds no version row.
    NoVersion,
    /// The newest stored version is the newest shipped version.
    Same,
    /// The newest stored version is above the newest shipped version.
    Above,
    /// The newest stored version is below the newest shipped version.
    Below,
}

/// The position of `stored_newest` against `shipped_newest`. Pure.
pub(crate) fn chain_position(stored_newest: Option<i64>, shipped_newest: i64) -> ChainPosition {
    match stored_newest {
        None => ChainPosition::NoVersion,
        Some(stored) => match stored.cmp(&shipped_newest) {
            Ordering::Equal => ChainPosition::Same,
            Ordering::Greater => ChainPosition::Above,
            Ordering::Less => ChainPosition::Below,
        },
    }
}

/// Why a stored chain is not the chain of a build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChainRefusal {
    /// The stored chain is a prefix of the shipped chain: an install of this
    /// build can migrate it; an app cannot use it.
    Older { stored: i64, own: i64 },
    /// The stored chain holds a version above the newest shipped version.
    Newer { stored: i64, own: i64 },
    /// A stored row's checksum differs from the shipped text of its version.
    Edited {
        version: i64,
        stored_checksum: Vec<u8>,
        own_checksum: Vec<u8>,
    },
    /// The stored chain is not a prefix of the shipped chain.
    NotOwnChain { content: SchemaContent },
}

/// How a stored chain compares with the shipped chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChainState {
    /// The stored chain equals the shipped chain.
    Current,
    /// The stored chain is not the shipped chain.
    Refused(ChainRefusal),
}

/// The state of the `stored` chain against the `shipped` chain. The checks
/// run in this order:
///
/// 0. no stored row: `NotOwnChain` with no version;
/// 1. a stored version above the newest shipped version: `Newer`;
/// 2. stored versions that are not the first versions of the shipped chain
///    (no row, a gap, or a version that the build does not ship):
///    `NotOwnChain`;
/// 3. a stored checksum that differs from the shipped checksum of its
///    version: `Edited` with the lowest such version;
/// 4. fewer stored rows than shipped migrations: `Older`;
/// 5. otherwise `Current`.
///
/// Pure. `stored` is ascending by version.
pub(crate) fn classify_chain(stored: &[StoredMigration], shipped: &ShippedChain) -> ChainState {
    let own = shipped.newest().version;
    let Some(newest) = stored.last() else {
        return ChainState::Refused(ChainRefusal::NotOwnChain {
            content: SchemaContent::OtherVersions {
                versions: Vec::new(),
            },
        });
    };
    if chain_position(Some(newest.version), own) == ChainPosition::Above {
        return ChainState::Refused(ChainRefusal::Newer {
            stored: newest.version,
            own,
        });
    }
    let matching = stored
        .iter()
        .zip(shipped.migrations())
        .filter(|(row, ship)| row.version == ship.version)
        .count();
    if matching != stored.len() {
        let versions = stored.iter().map(|row| row.version).collect();
        return ChainState::Refused(ChainRefusal::NotOwnChain {
            content: SchemaContent::OtherVersions { versions },
        });
    }
    let edited = stored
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
    match stored.len() == shipped.len() {
        true => ChainState::Current,
        false => ChainState::Refused(ChainRefusal::Older {
            stored: newest.version,
            own,
        }),
    }
}

#[cfg(test)]
mod tests;
