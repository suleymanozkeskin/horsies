//! What a process remembers of the registry for its sends and its starts: the defaults of
//! a task, the priority of a queue, the retention class of a workflow version, and the id
//! of a retention class.
//!
//! A registration can change the first three at any time, so a remembered value is only a
//! guess. A send, or the start of one workflow run, writes it only after a compare with
//! the registry. The statement that writes the send (`broker::send_in_one_statement`) or
//! the start (`workflow_engine::start_statement`) compares it with the registry rows and
//! writes nothing when it differs. When that statement writes nothing, the call reads the
//! registry and compares. A call whose guess the registry no longer gives writes nothing;
//! it forgets the value ([`SendDefaultsCache::forget`],
//! [`SendDefaultsCache::forget_workflow_class`]) and is built again from a read of the
//! registry. No other path may use a remembered default.
//!
//! The id of a retention class never changes. An absent row is never remembered: the
//! next registration can write it. So the size is bounded by the rows of the registry.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use perennial_core_model::core::declarations::{RetentionFamily, RetentionKind};

/// What the registry gives a send for the facts that the call leaves out: the
/// attempts of the task, the priority of the queue that the task is
/// registered on, the priorities of the queues that the items name, and the
/// task's registered retention class (if any).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskSendDefaults {
    /// The stored options that `max_attempts` comes from.
    pub(crate) options_id: i32,
    pub(crate) max_attempts: i16,
    pub(crate) task_queue_priority: i16,
    pub(crate) named_queues: HashMap<String, i16>,
    pub(crate) retention_class_id: Option<i16>,
}

impl TaskSendDefaults {
    /// The priority of a run that names `queue` and `priority`: its own
    /// priority, or the priority of its queue. `queue` must be a queue that
    /// the read of these defaults named.
    pub(crate) fn priority_of(&self, queue: Option<&str>, priority: Option<i16>) -> i16 {
        priority.unwrap_or_else(|| self.queue_priority(queue))
    }

    /// The priority of `queue`, or of the queue of the task.
    pub(crate) fn queue_priority(&self, queue: Option<&str>) -> i16 {
        queue
            .and_then(|queue| self.named_queues.get(queue).copied())
            .unwrap_or(self.task_queue_priority)
    }

    /// The facts that the statement of a send compares for an item on `queue` (`None`:
    /// the queue of the task), as these defaults give them. `queue` must be a queue that
    /// the read of these defaults named. Pure.
    pub(crate) fn compared_facts(&self, queue: Option<&str>) -> ComparedFacts {
        ComparedFacts {
            options_id: self.options_id,
            queue_priority: self.queue_priority(queue),
            retention_class_id: self.retention_class_id,
        }
    }
}

/// The registry facts that the statement of a send compares for one target, a task with
/// the queue of an item. The statement writes only when the registry rows hold all of
/// them. Both forms of the statement take their expected values from this type, and so
/// does the read that tells why a statement wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ComparedFacts {
    /// The stored options of the task. A registration that changes an option of the task
    /// gives the task other stored options, with another id.
    pub(crate) options_id: i32,
    /// The priority of the queue of the item.
    pub(crate) queue_priority: i16,
    /// The retention class of the task. The statement does not compare `None`.
    pub(crate) retention_class_id: Option<i16>,
}

#[derive(Debug, Default)]
struct Remembered {
    /// The defaults of each task, with no named queue.
    tasks: HashMap<String, TaskSendDefaults>,
    queue_priorities: HashMap<String, i16>,
    /// The retention class of each workflow version, keyed by workflow name so
    /// lookups borrow `&str` without allocating a `String`.
    workflow_classes: HashMap<String, Vec<(i16, i16)>>,
    classes: HashMap<(i16, i16, Option<i16>), i16>,
}

/// The registry facts that the sends of one pool remember.
#[derive(Debug, Default)]
pub(crate) struct SendDefaultsCache {
    remembered: Mutex<Remembered>,
}

impl SendDefaultsCache {
    fn lock(&self) -> MutexGuard<'_, Remembered> {
        self.remembered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The defaults of `task_name` with the priorities of `queues`, when every one of
    /// them is remembered.
    pub(crate) fn find(&self, task_name: &str, queues: &[&str]) -> Option<TaskSendDefaults> {
        let remembered = self.lock();
        let mut defaults = remembered.tasks.get(task_name)?.clone();
        for queue in queues {
            let priority = remembered.queue_priorities.get(*queue).copied()?;
            let _earlier: Option<i16> = defaults.named_queues.insert((*queue).to_owned(), priority);
        }
        Some(defaults)
    }

    /// Keeps `defaults`, which a read of the registry just gave for `task_name`.
    pub(crate) fn remember(&self, task_name: &str, defaults: &TaskSendDefaults) {
        let mut remembered = self.lock();
        remembered
            .queue_priorities
            .extend(defaults.named_queues.clone());
        let task = TaskSendDefaults {
            named_queues: HashMap::new(),
            ..defaults.clone()
        };
        let _earlier: Option<TaskSendDefaults> =
            remembered.tasks.insert(task_name.to_owned(), task);
    }

    /// Forgets the defaults of `task_name` and the priority of every queue.
    pub(crate) fn forget(&self, task_name: &str) {
        let mut remembered = self.lock();
        let _known: Option<TaskSendDefaults> = remembered.tasks.remove(task_name);
        remembered.queue_priorities.clear();
    }

    /// The retention class of version `version` of the workflow `workflow_name`, when a
    /// read of the registry gave it. It is a guess: only a start that compares it with the
    /// registry may use it.
    pub(crate) fn workflow_class(&self, workflow_name: &str, version: i16) -> Option<i16> {
        let remembered = self.lock();
        remembered
            .workflow_classes
            .get(workflow_name)?
            .iter()
            .find(|(v, _)| *v == version)
            .map(|(_, class_id)| *class_id)
    }

    /// Keeps `class_id`, which a read of the registry just gave as the retention class of
    /// version `version` of the workflow `workflow_name`.
    pub(crate) fn remember_workflow_class(&self, workflow_name: &str, version: i16, class_id: i16) {
        let mut remembered = self.lock();
        if let Some(versions) = remembered.workflow_classes.get_mut(workflow_name) {
            if let Some((_, existing)) = versions.iter_mut().find(|(v, _)| *v == version) {
                *existing = class_id;
            } else {
                versions.push((version, class_id));
            }
            return;
        }
        let _earlier = remembered
            .workflow_classes
            .insert(workflow_name.to_owned(), vec![(version, class_id)]);
    }

    /// Forgets the retention class of version `version` of the workflow `workflow_name`.
    pub(crate) fn forget_workflow_class(&self, workflow_name: &str, version: i16) {
        let mut remembered = self.lock();
        let empty = match remembered.workflow_classes.get_mut(workflow_name) {
            Some(versions) => {
                versions.retain(|(v, _)| *v != version);
                versions.is_empty()
            }
            None => false,
        };
        if empty {
            let _removed = remembered.workflow_classes.remove(workflow_name);
        }
    }

    /// The id of the retention class `kind` of `family`, when a read found it.
    pub(crate) fn class(&self, family: RetentionFamily, kind: RetentionKind) -> Option<i16> {
        let key = (family.as_i16(), kind.code(), kind.period_days());
        self.lock().classes.get(&key).copied()
    }

    /// Keeps the id `class_id` of the retention class `kind` of `family`.
    pub(crate) fn remember_class(
        &self,
        family: RetentionFamily,
        kind: RetentionKind,
        class_id: i16,
    ) {
        let key = (family.as_i16(), kind.code(), kind.period_days());
        let _same: Option<i16> = self.lock().classes.insert(key, class_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults(queues: &[(&str, i16)]) -> TaskSendDefaults {
        TaskSendDefaults {
            options_id: 3,
            max_attempts: 2,
            task_queue_priority: 40,
            named_queues: queues
                .iter()
                .map(|(queue, priority)| ((*queue).to_owned(), *priority))
                .collect(),
            retention_class_id: Some(1),
        }
    }

    #[test]
    fn the_defaults_are_found_only_with_every_named_queue() {
        let cache = SendDefaultsCache::default();
        assert_eq!(cache.find("t", &[]), None);
        cache.remember("t", &defaults(&[("fast", 5)]));
        assert_eq!(cache.find("t", &[]), Some(defaults(&[])));
        assert_eq!(cache.find("t", &["fast"]), Some(defaults(&[("fast", 5)])));
        assert_eq!(cache.find("t", &["fast", "slow"]), None);
        cache.forget("t");
        assert_eq!(cache.find("t", &[]), None);
    }

    #[test]
    fn a_priority_is_the_own_one_or_the_one_of_the_queue() {
        let known = defaults(&[("fast", 5)]);
        assert_eq!(known.priority_of(Some("fast"), Some(9)), 9);
        assert_eq!(known.priority_of(Some("fast"), None), 5);
        assert_eq!(known.priority_of(None, None), 40);
    }

    #[test]
    fn the_class_of_a_workflow_version_is_kept_for_its_name_and_version_until_it_is_forgotten() {
        let cache = SendDefaultsCache::default();
        assert_eq!(cache.workflow_class("flow", 1), None);
        cache.remember_workflow_class("flow", 1, 3);
        cache.remember_workflow_class("flow", 2, 4);
        assert_eq!(cache.workflow_class("flow", 1), Some(3));
        assert_eq!(cache.workflow_class("flow", 2), Some(4));
        assert_eq!(cache.workflow_class("other", 1), None);
        cache.remember_workflow_class("flow", 1, 5);
        assert_eq!(cache.workflow_class("flow", 1), Some(5));
        cache.forget_workflow_class("flow", 1);
        assert_eq!(cache.workflow_class("flow", 1), None);
        assert_eq!(cache.workflow_class("flow", 2), Some(4));
    }

    #[test]
    fn workflow_class_lookup_and_version_update_reuse_stored_name_key() {
        let cache = SendDefaultsCache::default();
        cache.remember_workflow_class("orders.checkout", 1, 3);
        let key_ptr = {
            let guard = cache.lock();
            guard
                .workflow_classes
                .get_key_value("orders.checkout")
                .expect("stored key")
                .0
                .as_ptr()
        };

        cache.remember_workflow_class("orders.checkout", 2, 4);
        cache.remember_workflow_class("orders.checkout", 1, 5);
        for _ in 0..100 {
            assert_eq!(cache.workflow_class("orders.checkout", 1), Some(5));
            assert_eq!(cache.workflow_class("orders.checkout", 2), Some(4));
        }

        let after_ptr = {
            let guard = cache.lock();
            guard
                .workflow_classes
                .get_key_value("orders.checkout")
                .expect("stored key")
                .0
                .as_ptr()
        };
        assert_eq!(
            after_ptr, key_ptr,
            "updates and lookups must reuse the stored workflow name key without reallocating"
        );
    }
}
