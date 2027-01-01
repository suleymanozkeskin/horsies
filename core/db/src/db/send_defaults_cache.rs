//! What a process remembers of the registry for its sends and its starts: the defaults of
//! a task with the ids that a send writes, the retention class of a workflow version, and the
//! id of a retention class.
//!
//! A registration can change the first two at any time, so a remembered value is only a
//! guess. A send, or the start of one workflow run, writes it only after a compare with
//! the registry. The statement that writes the send (`broker::send_in_one_statement`)
//! compares the digest of the registry ([`RegistryDigest`]), and the statement of the start
//! (`workflow_engine::start_statement`) compares the class. It writes nothing when it differs.
//! When that statement writes nothing, the call reads the registry and compares. A call whose
//! guess the registry no longer gives writes nothing; it forgets the value
//! ([`SendDefaultsCache::forget`], [`SendDefaultsCache::forget_workflow_class`]) and is built
//! again from a read of the registry. No other path may use a remembered default.
//!
//! The id of a retention class means that class only, also after a failover that lost its
//! row (`RetentionClassDeclaration::id_of_a_new_class`). An absent row is never remembered: the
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
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use uuid::Uuid;

use perennial_core_model::core::declarations::{RetentionFamily, RetentionKind};

/// The digest that the registry holds of its own rows: of each row and column that a send takes
/// an id or an option from (`perennial_registry_digest()` of the schema). The last step of each
/// registration stores it.
///
/// Two equal digests mean equal rows. So an id that a process read with a digest means the same
/// task, options and route while the registry has that digest, also after a failover that lost
/// the last registration and gave the id to another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RegistryDigest(Uuid);

impl RegistryDigest {
    /// The digest `stored`, as the registry holds it. Pure.
    pub const fn of_stored(stored: Uuid) -> Self {
        Self(stored)
    }

    /// The digest as the registry holds it: the value that a statement compares. Pure.
    pub const fn stored(self) -> Uuid {
        self.0
    }
}

/// The route of the attempts of a task on one queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteOnQueue {
    Registered {
        route_id: i32,
    },
    /// No registered task with the mode of this task is on the queue.
    NotRegistered,
}

/// What the registry gives a task for one queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueOfTask {
    pub priority: i16,
    pub route: RouteOnQueue,
}

/// Whether the runs of a task take a place of a run limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunLimitOfTask {
    Unlimited,
    Limited,
}

/// What one read of the registry gives the sends of one task: the options that a call can
/// leave out, the ids that a send writes, and the digest of the registry that they come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSendDefaults {
    /// The registry that gave every other field.
    pub registry: RegistryDigest,
    /// The task that the read asked for. It is shared, so a send copies no name.
    pub task_name: Arc<str>,
    pub task_name_id: i32,
    /// The stored options that `max_attempts` comes from.
    pub options_id: i32,
    pub max_attempts: i16,
    pub run_limit: RunLimitOfTask,
    pub retention_class_id: Option<i16>,
    /// The queue that the task is registered on.
    pub own_queue: QueueOfTask,
    /// The queues that the items of the call name.
    pub named_queues: HashMap<String, QueueOfTask>,
}

impl TaskSendDefaults {
    /// The priority of a run that names `queue` and `priority`: its own
    /// priority, or the priority of its queue.
    ///
    /// Panics as [`TaskSendDefaults::target`] for a queue, when the run names no priority.
    pub fn priority_of(&self, queue: Option<&str>, priority: Option<i16>) -> i16 {
        priority.unwrap_or_else(|| self.queue_priority(queue))
    }

    /// The priority of `queue`, or of the queue of the task.
    ///
    /// Panics as [`TaskSendDefaults::target`] for a queue.
    pub fn queue_priority(&self, queue: Option<&str>) -> i16 {
        self.queue(queue).priority
    }

    /// What the registry gives the task for `queue` (`None`: its own queue). Pure.
    ///
    /// Panics for a queue that the read of these defaults did not ask for: the run would go to
    /// the queue of the task.
    fn queue(&self, queue: Option<&str>) -> QueueOfTask {
        let Some(name) = queue else {
            return self.own_queue;
        };
        match self.named_queues.get(name) {
            Some(named) => *named,
            None => panic!(
                "a send of the task {} names the queue {name}, and its read did not ask for it",
                self.task_name
            ),
        }
    }

    /// The ids that the statement of a send writes for an item of the task `task_name` on `queue`
    /// (`None`: the queue of the task). Pure. Every statement of a send takes its ids here.
    ///
    /// Errors: [`NoTarget`], when only the transaction can send the item.
    ///
    /// Panics for another task than the one of these defaults, and for a queue that their read
    /// did not ask for: the run would be one of this task, or on its queue.
    pub fn target(
        &self,
        task_name: &str,
        queue: Option<&str>,
    ) -> Result<RegisteredTarget, NoTarget> {
        assert!(
            *self.task_name == *task_name,
            "a send of the task {task_name} has the ids of the task {}",
            self.task_name
        );
        match (self.run_limit, self.queue(queue).route) {
            (RunLimitOfTask::Limited, _) => Err(NoTarget::TaskHasARunLimit),
            (RunLimitOfTask::Unlimited, RouteOnQueue::NotRegistered) => {
                Err(NoTarget::NoRouteOnTheQueue)
            }
            (RunLimitOfTask::Unlimited, RouteOnQueue::Registered { route_id }) => {
                Ok(RegisteredTarget {
                    registry: self.registry,
                    task_name_id: self.task_name_id,
                    options_id: self.options_id,
                    route_id,
                })
            }
        }
    }

    /// Whether the route of an item on `queue` (`None`: the queue of the task) is known to have
    /// the priority `priority`. Pure.
    pub fn priority_on_route(&self, queue: Option<&str>, priority: i16) -> PriorityOnRoute {
        match queue {
            None if priority == self.own_queue.priority => PriorityOnRoute::GivenByTheRegistration,
            None | Some(_) => PriorityOnRoute::NotKnown,
        }
    }
}

/// The ids that the statement of a send writes for one target, a task with the queue of an
/// item, and the registry that gave them. The statement writes only while the registry still has
/// this digest. Each form of the statement takes its ids from this type, and so does the read
/// that tells why a statement wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RegisteredTarget {
    pub registry: RegistryDigest,
    pub task_name_id: i32,
    /// The stored options of the task. A registration that changes an option of the task
    /// gives the task other stored options, with another id.
    pub options_id: i32,
    pub route_id: i32,
}

/// Why the statement of a send has no target for an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoTarget {
    /// Only the transaction gives the run a place of the limit.
    TaskHasARunLimit,
    /// The task has no route on the queue of the item: the transaction names the refusal.
    NoRouteOnTheQueue,
}

/// Whether a route is known to have the priority of a send. A claim reads only the priorities
/// that a route has, so a run with another one waits for ever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriorityOnRoute {
    /// The registration that stored the digest gave the route of the task the priority of its
    /// queue. Such a row is never deleted.
    GivenByTheRegistration,
    /// The statement must look for it. An earlier send can have written it, and a failover can
    /// have lost that send.
    NotKnown,
}

/// The tasks that the reads of one registry gave.
#[derive(Debug)]
struct TasksOfARegistry {
    registry: RegistryDigest,
    /// The defaults of each task, with every queue that a send of the task named.
    defaults: HashMap<Arc<str>, TaskSendDefaults>,
}

#[derive(Debug, Default)]
struct Remembered {
    /// The tasks of the newest registry that a read gave. `None` before the first read.
    tasks: Option<TasksOfARegistry>,
    /// The retention class of each workflow version, keyed by workflow name so
    /// lookups borrow `&str` without allocating a `String`.
    workflow_classes: HashMap<String, Vec<(i16, i16)>>,
    classes: HashMap<(i16, i16, Option<i16>), i16>,
}

/// The registry facts that the sends of one pool remember.
#[derive(Debug, Default)]
pub struct SendDefaultsCache {
    remembered: Mutex<Remembered>,
}

impl SendDefaultsCache {
    fn lock(&self) -> MutexGuard<'_, Remembered> {
        self.remembered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The defaults of `task_name` with the queues `queues`, when every one of them is
    /// remembered.
    pub fn find(&self, task_name: &str, queues: &[&str]) -> Option<TaskSendDefaults> {
        let remembered = self.lock();
        let known = remembered.tasks.as_ref()?.defaults.get(task_name)?;
        let mut named_queues = HashMap::with_capacity(queues.len());
        for queue in queues {
            let named = known.named_queues.get(*queue).copied()?;
            let _same: Option<QueueOfTask> = named_queues.insert((*queue).to_owned(), named);
        }
        Some(TaskSendDefaults {
            registry: known.registry,
            task_name: Arc::clone(&known.task_name),
            task_name_id: known.task_name_id,
            options_id: known.options_id,
            max_attempts: known.max_attempts,
            run_limit: known.run_limit,
            retention_class_id: known.retention_class_id,
            own_queue: known.own_queue,
            named_queues,
        })
    }

    /// Keeps `defaults`, which a read of the registry just gave for their task. When they come
    /// from another registry than the tasks before, those tasks are forgotten: no send can write
    /// their ids any more.
    pub fn remember(&self, defaults: &TaskSendDefaults) {
        let mut remembered = self.lock();
        let of_this_registry = remembered
            .tasks
            .take()
            .filter(|tasks| tasks.registry == defaults.registry);
        let tasks = remembered
            .tasks
            .insert(of_this_registry.unwrap_or_else(|| TasksOfARegistry {
                registry: defaults.registry,
                defaults: HashMap::new(),
            }));
        if let Some(known) = tasks.defaults.get_mut(&defaults.task_name) {
            known.named_queues.extend(
                defaults
                    .named_queues
                    .iter()
                    .map(|(queue, named)| (queue.clone(), *named)),
            );
            return;
        }
        let _none: Option<TaskSendDefaults> = tasks
            .defaults
            .insert(Arc::clone(&defaults.task_name), defaults.clone());
    }

    /// Forgets the defaults of `task_name`.
    pub fn forget(&self, task_name: &str) {
        if let Some(tasks) = self.lock().tasks.as_mut() {
            let _known: Option<TaskSendDefaults> = tasks.defaults.remove(task_name);
        }
    }

    /// The retention class of version `version` of the workflow `workflow_name`, when a
    /// read of the registry gave it. It is a guess: only a start that compares it with the
    /// registry may use it.
    pub fn workflow_class(&self, workflow_name: &str, version: i16) -> Option<i16> {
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
    pub fn remember_workflow_class(&self, workflow_name: &str, version: i16, class_id: i16) {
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
    pub fn forget_workflow_class(&self, workflow_name: &str, version: i16) {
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
    pub fn class(&self, family: RetentionFamily, kind: RetentionKind) -> Option<i16> {
        let key = (family.as_i16(), kind.code(), kind.period_days());
        self.lock().classes.get(&key).copied()
    }

    /// Keeps the id `class_id` of the retention class `kind` of `family`.
    pub fn remember_class(&self, family: RetentionFamily, kind: RetentionKind, class_id: i16) {
        let key = (family.as_i16(), kind.code(), kind.period_days());
        let _same: Option<i16> = self.lock().classes.insert(key, class_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGISTRY: RegistryDigest = RegistryDigest::of_stored(Uuid::from_u128(1));
    const NEXT_REGISTRY: RegistryDigest = RegistryDigest::of_stored(Uuid::from_u128(2));

    fn queue(priority: i16) -> QueueOfTask {
        QueueOfTask {
            priority,
            route: RouteOnQueue::Registered {
                route_id: i32::from(priority) + 100,
            },
        }
    }

    fn defaults(queues: &[(&str, i16)]) -> TaskSendDefaults {
        TaskSendDefaults {
            registry: REGISTRY,
            task_name: "t".into(),
            task_name_id: 8,
            options_id: 3,
            max_attempts: 2,
            run_limit: RunLimitOfTask::Unlimited,
            retention_class_id: Some(1),
            own_queue: queue(40),
            named_queues: queues
                .iter()
                .map(|(name, priority)| ((*name).to_owned(), queue(*priority)))
                .collect(),
        }
    }

    #[test]
    fn the_defaults_are_found_only_with_every_named_queue() {
        let cache = SendDefaultsCache::default();
        assert_eq!(cache.find("t", &[]), None);
        cache.remember(&defaults(&[("fast", 5)]));
        assert_eq!(cache.find("t", &[]), Some(defaults(&[])));
        assert_eq!(cache.find("t", &["fast"]), Some(defaults(&[("fast", 5)])));
        assert_eq!(cache.find("t", &["fast", "slow"]), None);
        cache.remember(&defaults(&[("slow", 90)]));
        assert_eq!(
            cache.find("t", &["fast", "slow"]),
            Some(defaults(&[("fast", 5), ("slow", 90)]))
        );
        cache.forget("t");
        assert_eq!(cache.find("t", &[]), None);
    }

    /// The ids of two registries are never mixed: a read that gives another digest drops every
    /// task and queue of the registry before.
    #[test]
    fn a_read_of_another_registry_forgets_the_tasks_of_the_one_before() {
        let cache = SendDefaultsCache::default();
        cache.remember(&defaults(&[("fast", 5)]));
        cache.remember(&TaskSendDefaults {
            task_name: "other".into(),
            ..defaults(&[])
        });
        let next = TaskSendDefaults {
            registry: NEXT_REGISTRY,
            ..defaults(&[])
        };

        cache.remember(&next);

        assert_eq!(cache.find("t", &[]), Some(next));
        assert_eq!(cache.find("t", &["fast"]), None);
        assert_eq!(cache.find("other", &[]), None);
    }

    #[test]
    fn a_priority_is_the_own_one_or_the_one_of_the_queue() {
        let known = defaults(&[("fast", 5)]);
        assert_eq!(known.priority_of(Some("fast"), Some(9)), 9);
        assert_eq!(known.priority_of(Some("fast"), None), 5);
        assert_eq!(known.priority_of(None, None), 40);
    }

    /// The registration gives only the own queue of a task its priority on the route.
    #[test]
    fn a_route_is_known_to_have_only_the_priority_of_the_own_queue() {
        let known = defaults(&[("fast", 5)]);
        let given = PriorityOnRoute::GivenByTheRegistration;
        assert_eq!(known.priority_on_route(None, 40), given);
        assert_eq!(known.priority_on_route(None, 5), PriorityOnRoute::NotKnown);
        let named = known.priority_on_route(Some("fast"), 5);
        assert_eq!(named, PriorityOnRoute::NotKnown);
    }

    #[test]
    fn a_target_has_the_route_of_its_queue_and_a_run_limit_or_no_route_gives_none() {
        let known = defaults(&[("fast", 5)]);
        let route_of = |queue| known.target("t", queue).map(|target| target.route_id);
        assert_eq!(route_of(None), Ok(140));
        assert_eq!(route_of(Some("fast")), Ok(105));
        let limited = TaskSendDefaults {
            run_limit: RunLimitOfTask::Limited,
            ..defaults(&[])
        };
        assert_eq!(limited.target("t", None), Err(NoTarget::TaskHasARunLimit));
        let no_route = TaskSendDefaults {
            own_queue: QueueOfTask {
                priority: 40,
                route: RouteOnQueue::NotRegistered,
            },
            ..defaults(&[])
        };
        assert_eq!(no_route.target("t", None), Err(NoTarget::NoRouteOnTheQueue));
    }

    /// The ids of one task on the run of another one would make a run of the wrong task.
    #[test]
    #[should_panic(expected = "a send of the task other has the ids of the task t")]
    fn the_ids_of_a_task_are_given_for_no_other_task() {
        let _target = defaults(&[]).target("other", None);
    }

    /// A run on a queue that no read gave must not go to the queue of its task.
    #[test]
    #[should_panic(expected = "names the queue slow, and its read did not ask for it")]
    fn a_queue_that_the_read_did_not_ask_for_gives_no_ids() {
        let _target = defaults(&[("fast", 5)]).target("t", Some("slow"));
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
