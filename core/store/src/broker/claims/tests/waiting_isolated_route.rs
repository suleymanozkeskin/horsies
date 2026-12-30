//! The look at the isolated routes of a worker with shared children only.

use super::*;

/// The isolated route of the default queue with the tasks `task_name_ids`.
async fn routes_of(fx: &TaskSendFixture, task_name_ids: Vec<i32>) -> (i32, IsolatedRoutes) {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues["default"];
    let route_id = route_id_for(&client, queue_id, 1).await;
    let routes = IsolatedRoutes {
        task_routes: vec![(route_id, queue_id)],
        wake_up_routes: Vec::new(),
        task_name_ids,
    };
    (route_id, routes)
}

async fn found(fx: &TaskSendFixture, routes: &IsolatedRoutes) -> Option<i32> {
    waiting_isolated_route(&fx.core, StatementLog::Off, routes)
        .await
        .expect("the look reads")
}

/// A due attempt on an isolated route is found only for a task that the worker
/// has a body for: no child starts for the work of other workers. A worker with
/// no isolated route finds nothing.
#[tokio::test]
async fn a_waiting_attempt_is_found_for_a_task_that_the_worker_has_a_body_for() {
    let fx = TaskSendFixture::new().await;
    let plain_task = fx.ids.task_names["plain_task"];
    let (route_id, with_body) = routes_of(&fx, vec![plain_task]).await;
    let without_body = IsolatedRoutes {
        task_name_ids: vec![plain_task + 1_000],
        ..with_body.clone()
    };
    assert_eq!(found(&fx, &with_body).await, None, "nothing waits");

    let _sent = send_plain(&fx, "plain_task", br#"{"x":1}"#).await;

    assert_eq!(found(&fx, &with_body).await, Some(route_id));
    assert_eq!(found(&fx, &without_body).await, None);
    assert_eq!(found(&fx, &IsolatedRoutes::default()).await, None);
}

/// Work of a paused queue waits for the resume of its queue, not for a child.
#[tokio::test]
async fn work_of_a_paused_queue_is_not_found() {
    let fx = TaskSendFixture::new().await;
    let (route_id, routes) = routes_of(&fx, vec![fx.ids.task_names["plain_task"]]).await;
    let _sent = send_plain(&fx, "plain_task", br#"{"x":1}"#).await;
    assert_eq!(found(&fx, &routes).await, Some(route_id));

    let _paused = pause_queue(
        &fx.core,
        StatementLog::Off,
        &QueuePauseRequest {
            queue_name: "default".to_owned(),
            command_id: mint_task_id().expect("a command id"),
            operator_reason: "the test pauses the queue".to_owned(),
        },
        None,
    )
    .await
    .expect("pause the queue");

    assert_eq!(found(&fx, &routes).await, None);
}
