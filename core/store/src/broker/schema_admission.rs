//! Whether the schema chain of a database serves this build: what one read of the
//! chain says, and the stop of a process whose build is too old for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::migrations::chain::minimum_admits_build;

/// What a beat read of the schema chain: the newest version and the highest
/// `min_compatible_version` of `perennial_migrations`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaRead {
    pub newest_version: i64,
    pub newest_minimum: i64,
}

/// A worker that must stop because the schema chain of its database serves
/// only builds of `minimum_compatible` and newer, and this build is
/// `own_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaStop {
    /// The newest version of the stored chain.
    pub newest_version: i64,
    /// The schema version of this build.
    pub own_version: i64,
    /// The oldest build version that the stored chain serves.
    pub minimum_compatible: i64,
}

impl SchemaStop {
    /// The stop that `read` asks of a build of `own_version`, if any: the
    /// highest minimum is above the build's version. Pure.
    pub const fn of_read(read: SchemaRead, own_version: i64) -> Option<SchemaStop> {
        match minimum_admits_build(read.newest_minimum, own_version) {
            false => Some(SchemaStop {
                newest_version: read.newest_version,
                own_version,
                minimum_compatible: read.newest_minimum,
            }),
            true => None,
        }
    }
}

impl std::fmt::Display for SchemaStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "the database schema is at version {} and serves builds of schema version {} and \
             newer; this build is schema version {}",
            self.newest_version, self.minimum_compatible, self.own_version,
        )
    }
}
