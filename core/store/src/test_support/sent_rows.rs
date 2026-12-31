//! What a send leaves for its task run: the rows that two ways of a send must write alike.

use tokio_postgres::Client;
use uuid::Uuid;

/// Everything that a send left for the task run `task_run_id`, as text: each column of its run
/// row and of its queue entry, the relations between their instants, the count of the feed
/// events that its run row gives, and the count of the notices of its route in the outbox. The
/// id and the instants are left out, so the text of two sends of the same request is equal.
///
/// Panics when the run has no row or no queue entry.
pub async fn left_for_the_run(client: &Client, task_run_id: Uuid) -> String {
    client
        .query_one(
            "SELECT jsonb_pretty(jsonb_build_object( \
                'run', to_jsonb(t) - '{id,sent_at,due_at,answer_due_at,deadline}'::text[], \
                'entry', to_jsonb(q) - '{task_run_id,due_at,deadline}'::text[], \
                'due_after_the_send', round(extract(epoch FROM t.due_at - t.sent_at) / 600), \
                'deadline_after_due', extract(epoch FROM t.deadline - t.due_at), \
                'answer_is_due', t.answer_due_at = t.due_at, \
                'entry_is_due', q.due_at = t.due_at, \
                'entry_has_the_deadline', q.deadline IS NOT DISTINCT FROM t.deadline, \
                'events', (SELECT count(*) FROM perennial.perennial_feed_pending f \
                           WHERE position(perennial.perennial_feed_event(1::smallint, t.id, \
                                     t.sent_by_workflow_run_id, t.origin, t.invocation, \
                                     t.task_name_id::bigint, t.sent_at, \
                                     CASE t.origin WHEN 7 THEN int4send(t.sent_by_step_seq) END, \
                                     NULL::text) IN f.events) > 0), \
                'route_has_its_priority', EXISTS (SELECT 1 FROM perennial.perennial_route_priorities p \
                                                  WHERE p.route_id = t.route_id AND p.priority = t.priority))) \
             FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
             WHERE t.id = $1",
            &[&task_run_id],
        )
        .await
        .unwrap_or_else(|cause| panic!("read what the send left for {task_run_id}: {cause:?}"))
        .get(0)
}

/// The notices that the outbox holds for the doorbells of routes.
pub async fn owed_doorbells(client: &Client) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE payload = $1",
            &[&crate::broker::enqueue_task::SEND_DOORBELL_PAYLOAD],
        )
        .await
        .expect("count the owed doorbells")
        .get(0)
}
