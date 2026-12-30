//! What a worker started with: the read gives back what the registration wrote,
//! and the table refuses a configuration with a missing part.

use std::time::Duration;

use super::worker_configuration::{read_worker_start, WorkerStartRead};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::{
    insert_worker_row_in_tx, ChildrenConfiguration, ModeConfiguration, StartedConfiguration,
    TurnConfiguration, TurnsConfiguration, WorkerConfiguration, WorkerIdentity,
};
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::config::worker_profile::{
    MemoryBytes, MemoryLimitSetting, TaskCount, TaskLimitSetting,
};

fn configuration() -> WorkerConfiguration {
    let limits = ChildrenConfiguration {
        children: 2,
        seats_per_child: 1,
        connections_per_child: 3,
        replaced_after: TaskLimitSetting::TaskLimit {
            tasks: TaskCount::try_from(100).expect("a task limit"),
        },
        replaced_above: MemoryLimitSetting::MemoryLimit {
            bytes: MemoryBytes::try_from(536_870_912).expect("a memory limit"),
        },
    };
    WorkerConfiguration {
        beat_interval: Duration::from_secs(30),
        self_stop_after: Duration::from_secs(120),
        drain_timeout: Duration::from_millis(300_500),
        claims_past_seats: 4,
        connections: 10,
        isolated: ModeConfiguration::Children(limits),
        shared_async: ModeConfiguration::Children(ChildrenConfiguration {
            seats_per_child: 20,
            connections_per_child: 21,
            replaced_after: TaskLimitSetting::NoTaskLimit {},
            replaced_above: MemoryLimitSetting::NoMemoryLimit {},
            ..limits
        }),
        shared_thread: ModeConfiguration::NoChildren,
        turns: TurnsConfiguration::Turns(TurnConfiguration {
            linger: Duration::ZERO,
            time_slice: Duration::from_secs(10),
            time_limit: Duration::from_secs(60),
            crash_limit: 3,
        }),
    }
}

async fn register(fx: &TaskSendFixture, configuration: StartedConfiguration) -> i32 {
    let mut client = crate::test_support::connect(fx.pool.url()).await;
    let tx = client.transaction().await.expect("begin");
    let worker = WorkerIdentity {
        pid: 4_321,
        hostname: "configured-host".to_owned(),
        process_name: "configured-worker".to_owned(),
        capabilities: vec![1],
        death_span: Duration::from_secs(185),
        settle_span: Duration::from_secs(35),
        claim_lease: Duration::from_secs(60),
        configuration,
    };
    let worker_id = insert_worker_row_in_tx(&tx, &worker)
        .await
        .expect("insert the worker row");
    tx.commit().await.expect("commit");
    worker_id
}

#[tokio::test]
async fn the_read_gives_back_what_the_registration_wrote() {
    let fx = TaskSendFixture::new().await;
    let no_workflow = WorkerConfiguration {
        isolated: ModeConfiguration::NoChildren,
        turns: TurnsConfiguration::NoWorkflows,
        ..configuration()
    };
    for started in [
        StartedConfiguration::OfProfile(Box::new(configuration())),
        StartedConfiguration::OfProfile(Box::new(no_workflow)),
        StartedConfiguration::NoProfile,
    ] {
        let worker_id = register(&fx, started.clone()).await;
        let read = read_worker_start(&fx.core, StatementLog::Off, worker_id)
            .await
            .expect("read the worker");
        let WorkerStartRead::Registered(worker) = read else {
            panic!("the worker {worker_id} is registered");
        };
        assert_eq!(worker.start.configuration, started);
        assert_eq!(worker.start.death_span, Duration::from_secs(185));
        assert_eq!(worker.start.claim_lease, Duration::from_secs(60));
        let priorities: Vec<i16> = worker.queues.iter().map(|each| each.priority).collect();
        assert!(
            !priorities.is_empty() && priorities.is_sorted(),
            "{priorities:?}"
        );
    }
    let read = read_worker_start(&fx.core, StatementLog::Off, 99_999).await;
    assert_eq!(read.expect("read"), WorkerStartRead::NotRegistered);
}

#[tokio::test]
async fn the_table_refuses_a_part_of_a_configuration_and_a_value_below_its_bound() {
    let fx = TaskSendFixture::new().await;
    let whole = register(
        &fx,
        StartedConfiguration::OfProfile(Box::new(configuration())),
    )
    .await;
    let none = register(&fx, StartedConfiguration::NoProfile).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    for (worker_id, change, constraint) in [
        (whole, "connections = NULL", "configuration_whole"),
        (
            whole,
            "beat_interval = interval '0'",
            "configuration_positive",
        ),
        (whole, "turn_crash_limit = NULL", "turns_whole"),
        (whole, "turn_crash_limit = 0", "turns_positive"),
        (whole, "isolated_connections = NULL", "isolated_whole"),
        (whole, "isolated_children = 0", "isolated_positive"),
        (whole, "shared_async_seats = NULL", "shared_async_whole"),
        (whole, "shared_async_seats = 0", "shared_async_positive"),
        (
            whole,
            "shared_thread_replaced_after_tasks = 5",
            "shared_thread_whole",
        ),
        (
            none,
            "shared_thread_children = 1, shared_thread_seats = 0, shared_thread_connections = 1",
            "shared_thread_",
        ),
    ] {
        let statement = format!(
            "UPDATE perennial.perennial_workers SET {change} WHERE worker_id = {worker_id}"
        );
        let refused = client.execute(&statement, &[]).await;
        let refused = refused.expect_err("the table refuses the change");
        let named = refused
            .as_db_error()
            .and_then(|error| error.constraint())
            .unwrap_or_default();
        assert!(
            named.starts_with(&format!("perennial_workers_{constraint}")),
            "{change}: {refused}"
        );
    }
}
