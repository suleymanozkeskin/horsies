//! Scenario QUE-01 queue wakes: a queue wake is sent on enqueue and on capacity change, and a live worker claims
//! before its poll.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use perennial::{Client, SendOutcome, TaskRunOpenCode, TaskRunState, WaitAnswer};
use perennial_e2e::flt_helpers::wait_body_starts;
use perennial_e2e::harness::{
    Scenario, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::queue_wakes::{self as program, WAKE_GATE, Woke};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const WAKE_BOUND: Duration = Duration::from_secs(3);

async fn route_channel(url: &str) -> String {
    let client = ledger::connect(url)
        .await
        .expect("connect for the route channel");
    let row = client
        .query_one(
            "SELECT cr.route_id::text FROM perennial.perennial_claim_routes cr \
             JOIN perennial.perennial_queues q ON q.queue_id = cr.queue_id \
             WHERE q.name = $1 AND cr.kind = 1 AND cr.execution_mode = 1",
            &[&program::QUEUE_NAME],
        )
        .await
        .expect("the route of the queue");
    let route: String = row.get(0);
    format!("perennial_route_{route}")
}

/// The channel that a returned permit of the queue is told on (`perennial_owe_permit_notice`).
async fn permit_channel(url: &str) -> String {
    let client = ledger::connect(url)
        .await
        .expect("connect for the permit channel");
    let row = client
        .query_one(
            "SELECT queue_id::text FROM perennial.perennial_queues WHERE name = $1",
            &[&program::QUEUE_NAME],
        )
        .await
        .expect("the id of the queue");
    let queue: String = row.get(0);
    format!("perennial_permits_queue_{queue}")
}

type Notifications = Arc<Mutex<Vec<tokio_postgres::Notification>>>;

async fn listen(
    url: &str,
    channels: [&str; 2],
) -> (
    tokio_postgres::Client,
    Notifications,
    tokio::task::JoinHandle<()>,
) {
    let (client, mut connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("connect for LISTEN");
    let notifications: Notifications = Arc::new(Mutex::new(Vec::new()));
    let collected = Arc::clone(&notifications);
    let driver = tokio::spawn(async move {
        loop {
            let message = std::future::poll_fn(|cx| connection.poll_message(cx)).await;
            match message {
                Some(Ok(tokio_postgres::AsyncMessage::Notification(notification))) => {
                    collected
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(notification);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    });
    for channel in channels {
        client
            .batch_execute(&format!("LISTEN {channel}"))
            .await
            .expect("LISTEN on a channel of the queue");
    }
    (client, notifications, driver)
}

async fn next_notification(
    notifications: &Notifications,
    bound: Duration,
) -> Option<tokio_postgres::Notification> {
    let deadline = Instant::now() + bound;
    loop {
        {
            let mut held = notifications
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !held.is_empty() {
                return Some(held.remove(0));
            }
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn drain_notifications(notifications: &Notifications) {
    tokio::time::sleep(Duration::from_millis(300)).await;
    notifications
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}

async fn wait_task_waiting(app: &Client, run: &program::QuickRef) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => match state.state {
                TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting => Some(()),
                TaskRunState::Open(_) | TaskRunState::Ended(_) => None,
            },
            Err(_) => None,
        },
        STEP_BOUND,
        "the blocked task waiting for the queue place",
    )
    .await;
}

async fn wait_for_woke(app: &Client, run: &program::QuickRef) -> Woke {
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the task did not end: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn que_01_a_send_and_a_freed_place_wake_the_worker_before_the_claim_poll() {
    let mut scenario = Scenario::start(WORKER, "que01_wakes")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::QueueWakes,
        mode: Mode::Isolated,
        build: perennial_e2e::selection::Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _worker = live_worker_id(&app, worker_pid).await;

    let warmup = when_range_open(async || app.send(program::quick_call("warmup")).await).await;
    let warmup_run = match warmup {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send warmup: {other:?}"),
    };
    let warmup_end = wait_for_woke(&app, &warmup_run).await;
    assert_eq!(
        warmup_end,
        Woke {
            key: "warmup".to_owned()
        },
        "warmup end"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;

    let channel = route_channel(&url).await;
    let freed_channel = permit_channel(&url).await;
    let (_listener, notifications, driver) = listen(&url, [&channel, &freed_channel]).await;

    let before = app
        .ops()
        .database_time()
        .await
        .expect("database time before the send");
    let sent = app.send(program::quick_call("sent")).await;
    let sent_run = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send sent: {other:?}"),
    };
    let enqueue_notices = next_notification(&notifications, WAKE_BOUND)
        .await
        .into_iter()
        .collect::<Vec<_>>();
    // The doorbell reaches this listener when it reaches the worker, so the body has not started here.
    // The scenario waits for the start, as its Python and TypeScript forms do, and then reads the times.
    let _started = wait_body_starts(&url, "wake_quick", "sent", 1).await;
    let starts = ledger::start_times(&url, "wake_quick")
        .await
        .expect("the wake_quick start times");
    let sent_end = wait_for_woke(&app, &sent_run).await;
    assert_eq!(
        sent_end,
        Woke {
            key: "sent".to_owned()
        },
        "sent end"
    );
    // guarantee: O8
    assert!(
        !enqueue_notices.is_empty() && enqueue_notices[0].channel() == channel,
        "{enqueue_notices:?}"
    );
    let sent_starts = starts.get("sent").expect("the sent body start");
    let delay = sent_starts[0].signed_duration_since(before);
    // guarantee: O8
    assert!(
        delay < chrono::Duration::from_std(WAKE_BOUND).expect("the wake bound fits"),
        "{delay:?}"
    );

    let hold = app.send(program::hold_call("hold")).await;
    let hold_run = match hold {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send hold: {other:?}"),
    };
    perennial_e2e::helpers::wait_body_keys(&url, "wake_hold", &["hold"], 1).await;
    let blocked = app.send(program::quick_call("blocked")).await;
    let blocked_run = match blocked {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send blocked: {other:?}"),
    };
    wait_task_waiting(&app, &blocked_run).await;
    drain_notifications(&notifications).await;
    ledger::open_gate(&url, WAKE_GATE)
        .await
        .expect("the hold gate opens");
    let capacity_notices = next_notification(&notifications, WAKE_BOUND)
        .await
        .into_iter()
        .collect::<Vec<_>>();
    let hold_end = wait_for_woke(&app, &hold_run).await;
    let blocked_end = wait_for_woke(&app, &blocked_run).await;
    assert_eq!(
        hold_end,
        Woke {
            key: "hold".to_owned()
        },
        "hold end"
    );
    assert_eq!(
        blocked_end,
        Woke {
            key: "blocked".to_owned()
        },
        "blocked end"
    );
    // guarantee: O8
    assert!(
        !capacity_notices.is_empty() && capacity_notices[0].channel() == freed_channel,
        "{capacity_notices:?}"
    );
    let hold_effect = ledger::effect_times(&url, "wake_hold")
        .await
        .expect("the wake_hold effect times");
    let hold_effect_at = hold_effect.get("hold").expect("the hold effect");
    let blocked_starts = ledger::body_starts(&url, Some("wake_quick"))
        .await
        .expect("the wake_quick body starts");
    let blocked_start = blocked_starts
        .iter()
        .filter(|start| start.key == "blocked")
        .collect::<Vec<_>>();
    assert_eq!(blocked_start.len(), 1, "{blocked_start:?}");
    let gap = blocked_start[0]
        .started_at
        .signed_duration_since(*hold_effect_at);
    // guarantee: O8
    assert!(
        gap < chrono::Duration::from_std(WAKE_BOUND).expect("the wake bound fits"),
        "{gap:?}"
    );

    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert!(
        matches!(exit, WorkerExit::Code(0)),
        "worker exit: {exit:?}; {}",
        scenario.workers.get(worker).log_tail()
    );
    assert_eq!(
        scenario
            .workers
            .get(worker)
            .leaked_children()
            .expect("check leaked children"),
        Vec::<u32>::new(),
        "w1 left child processes"
    );
    driver.abort();
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
