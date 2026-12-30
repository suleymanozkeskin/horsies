//! The schedules that the code of an app owns.

use std::time::Duration;

use super::{RetentionClassDeclaration, RetentionFamily, RetentionKind};
use crate::core::config::schedule::SchedulePattern;

/// Target of a code-owned schedule (`perennial_schedule_definitions`), with the
/// retention kind of the runs it fires. The family of the retention class is
/// the family of the target, so a task schedule with a workflow retention
/// class and a workflow schedule with a task class cannot be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleTargetSpec {
    Task {
        task_name: String,
        priority: Option<i16>,
        deadline_after: Option<Duration>,
        retention: RetentionKind,
    },
    Workflow {
        workflow_name: String,
        /// The version that every fire starts (1 to 32,767): the version that
        /// the schedule declares, not the newest one at the fire.
        version: i16,
        retention: RetentionKind,
    },
}

/// Code-owned schedule declaration (`owner = 1`).
///
/// Holds only the v9 inputs that a client declares. During registration
/// ([`register_worker`](crate::broker::registries::register_worker)), the core
/// resolves the retention class id, encodes `input` with the app codec, computes
/// the canonical pattern text, `request_digest` and `config_hash`, and computes
/// `next_fire_at` from the database clock (`perennial.perennial_now()`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeScheduleDeclaration {
    pub name: String,
    pub target: ScheduleTargetSpec,
    pub pattern: SchedulePattern,
    pub time_zone: String,
    pub catch_up: i32,
    /// Plain input bytes (UTF-8 JSON); encoded with the app codec during registration.
    pub input: Vec<u8>,
}

impl CodeScheduleDeclaration {
    /// The retention class of the runs that the schedule fires: the kind of
    /// the target, in the family of the target.
    pub const fn retention_class(&self) -> RetentionClassDeclaration {
        match &self.target {
            ScheduleTargetSpec::Task { retention, .. } => RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: *retention,
            },
            ScheduleTargetSpec::Workflow { retention, .. } => RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: *retention,
            },
        }
    }
}

/// The code schedules that one service owns, under the name of their set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleSetDeclaration {
    /// 1 to 255 bytes.
    pub name: String,
    /// Empty: the registration removes every schedule of the set.
    pub schedules: Vec<CodeScheduleDeclaration>,
}

/// The code schedules of an app. A registration writes and deletes only
/// schedules of its own set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeSchedules {
    /// The app owns no schedule set: its registration writes and deletes no
    /// schedule.
    NoSet,
    Set(ScheduleSetDeclaration),
}

impl CodeSchedules {
    /// The schedules of the set; none without a set. Pure.
    pub fn listed(&self) -> &[CodeScheduleDeclaration] {
        match self {
            Self::NoSet => &[],
            Self::Set(set) => &set.schedules,
        }
    }

    /// The schedules of the set `test-set`.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn test_set(schedules: Vec<CodeScheduleDeclaration>) -> Self {
        Self::Set(ScheduleSetDeclaration {
            name: "test-set".to_owned(),
            schedules,
        })
    }

    /// The schedules of the set, to change them; it makes the empty set
    /// `test-set` when there is no set.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn listed_mut(&mut self) -> &mut Vec<CodeScheduleDeclaration> {
        if *self == Self::NoSet {
            *self = Self::test_set(Vec::new());
        }
        match self {
            Self::Set(set) => &mut set.schedules,
            Self::NoSet => panic!("the set is made above"),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl CodeScheduleDeclaration {
    /// The schedule `name` of the task `task_name`: no priority and no deadline,
    /// a retention of 14 days, UTC, a catch-up of 1 and the input `{}`.
    pub(crate) fn test_of_task(name: &str, task_name: &str, pattern: SchedulePattern) -> Self {
        Self {
            name: name.to_owned(),
            target: ScheduleTargetSpec::Task {
                task_name: task_name.to_owned(),
                priority: None,
                deadline_after: None,
                retention: RetentionKind::Period { days: 14 },
            },
            pattern,
            time_zone: "UTC".to_owned(),
            catch_up: 1,
            input: b"{}".to_vec(),
        }
    }
}
