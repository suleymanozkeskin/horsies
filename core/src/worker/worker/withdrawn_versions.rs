//! The workflow versions that a worker registered and that a child process of it
//! has no code of: the code changed under the running worker, and a child that
//! started later loaded the new one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use super::WorkerCoordinator;

/// The ids of the withdrawn workflow versions: at most the registered ones.
#[derive(Debug, Default)]
pub(super) struct WithdrawnVersions(Mutex<BTreeSet<i32>>);

/// Whether a version was withdrawn by this call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VersionWithdrawn {
    Now,
    Before,
}

impl WithdrawnVersions {
    fn withdraw(&self, workflow_version_id: i32) -> VersionWithdrawn {
        let mut withdrawn = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match withdrawn.insert(workflow_version_id) {
            true => VersionWithdrawn::Now,
            false => VersionWithdrawn::Before,
        }
    }

    pub(super) fn holds(&self, workflow_version_id: i32) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&workflow_version_id)
    }
}

impl WorkerCoordinator {
    /// The worker claims no wake-up of the version `workflow_version_id` any
    /// more. Its registration does not change: a restart of the worker reads the
    /// new code. Writes nothing to the database.
    pub(crate) fn withdraw_workflow_version(&self, workflow_version_id: i32) -> VersionWithdrawn {
        self.withdrawn_versions.withdraw(workflow_version_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_is_withdrawn_once_and_alone() {
        let withdrawn = WithdrawnVersions::default();
        assert_eq!(withdrawn.withdraw(7), VersionWithdrawn::Now);
        assert_eq!(withdrawn.withdraw(7), VersionWithdrawn::Before);
        assert!(withdrawn.holds(7));
        assert!(!withdrawn.holds(8));
    }
}
