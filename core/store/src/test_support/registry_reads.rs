//! What a read of the registry gives the sends of a task, for a test that gives a statement its
//! ids by hand. A client reads it with `wire_task_send_defaults` of the operations.

use perennial_core_db::db::send_defaults_cache::{
    QueueOfTask, RegistryDigest, RouteOnQueue, RunLimitOfTask, TaskSendDefaults,
};
use uuid::Uuid;

use super::sql::{self, Target};

/// What the registry of `database` gives the sends of the queued task `task` now, with every
/// registered queue as a named one. The attempts are 1: a statement takes those of its item.
pub async fn defaults_of<'t>(database: impl Into<Target<'t>>, task: &str) -> TaskSendDefaults {
    let row = sql::query(
        "SELECT s.registry_digest, t.task_name_id, t.options_id, t.run_limit_id IS NOT NULL AS limited, \
                t.retention_class_id, q.priority, r.route_id, n.queues, n.priorities, n.routes \
         FROM perennial.perennial_task_names t \
         CROSS JOIN perennial.perennial_cluster_settings s \
         JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
         LEFT JOIN perennial.perennial_claim_routes r \
           ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
         CROSS JOIN LATERAL ( \
             SELECT array_agg(named.name) AS queues, array_agg(named.priority) AS priorities, \
                    array_agg(route.route_id) AS routes \
             FROM perennial.perennial_queues named \
             LEFT JOIN perennial.perennial_claim_routes route \
               ON route.kind = 1 AND route.queue_id = named.queue_id \
              AND route.execution_mode = t.execution_mode \
         ) n \
         WHERE t.name = $1",
    )
    .bind(task)
    .fetch_one(database)
    .await
    .expect("the registration of a queued task");
    let queue = |priority: i16, route: Option<i32>| QueueOfTask {
        priority,
        route: match route {
            Some(route_id) => RouteOnQueue::Registered { route_id },
            None => RouteOnQueue::NotRegistered,
        },
    };
    let queues: Vec<String> = row.get("queues");
    let priorities: Vec<i16> = row.get("priorities");
    let routes: Vec<Option<i32>> = row.get("routes");
    TaskSendDefaults {
        registry: RegistryDigest::of_stored(row.get("registry_digest")),
        task_name: task.into(),
        task_name_id: row.get("task_name_id"),
        options_id: row.get("options_id"),
        max_attempts: 1,
        run_limit: match row.get("limited") {
            true => RunLimitOfTask::Limited,
            false => RunLimitOfTask::Unlimited,
        },
        retention_class_id: row.get("retention_class_id"),
        own_queue: queue(row.get("priority"), row.get("route_id")),
        named_queues: queues
            .into_iter()
            .zip(priorities.into_iter().zip(routes))
            .map(|(name, (priority, route))| (name, queue(priority, route)))
            .collect(),
    }
}

/// `defaults` as a process holds them that read the registry before its last change.
pub fn of_an_older_registry(defaults: &TaskSendDefaults) -> TaskSendDefaults {
    TaskSendDefaults {
        registry: RegistryDigest::of_stored(Uuid::new_v4()),
        ..defaults.clone()
    }
}

/// The statement that ends a change of registry rows that a test makes by hand, as a registration
/// ends its own: it gives the route of each task the priority of its queue, and it stores the
/// digest of the rows.
pub const END_OF_A_REGISTRATION_SQL: &str = "WITH pair AS ( \
         INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT DISTINCT r.route_id, q.priority \
         FROM perennial.perennial_task_names t \
         JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
         JOIN perennial.perennial_claim_routes r \
           ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
         ON CONFLICT (route_id, priority) DO NOTHING \
     ) \
     UPDATE perennial.perennial_cluster_settings \
     SET registry_digest = perennial.perennial_registry_digest()";

/// Runs [`END_OF_A_REGISTRATION_SQL`] after the change of a deploy that a test made by hand.
pub async fn end_the_deploy<'t>(database: impl Into<Target<'t>>) {
    let stored = sql::query(END_OF_A_REGISTRATION_SQL)
        .execute(database)
        .await
        .expect("store the digest of the registry");
    assert_eq!(stored.rows_affected(), 1, "the row of the cluster settings");
}
