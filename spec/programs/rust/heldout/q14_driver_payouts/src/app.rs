use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, ScheduleSet, Scheduler,
    SharedAsyncProcesses, SharedProcessSpec, Worker,
};

use super::schedules::weekly_payout_schedule;
use super::tasks::{DispatchWeeklyPayouts, PayDriver};

/// The number of scheduler + worker nodes.
pub const SCHEDULER_NODE_COUNT: u8 = 3;

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<PayDriver>()
        .task::<DispatchWeeklyPayouts>()
        .schedules(ScheduleSet::new("driver-payouts").schedule(weekly_payout_schedule()))
}

/// Builds one of the high-availability scheduler + worker nodes. Perennial fires each Monday 06:00 fire time once
/// across all schedulers.
pub fn create_ha_scheduler_node(
    database_url: &str,
    replica_id: u8,
) -> Result<Client, InvalidConfig> {
    let spec = SharedProcessSpec {
        count: 2,
        seats_per_process: 32,
        max_drain_time: Duration::from_secs(60),
    };
    let worker = Worker::new(format!("rideshare-payout-node-{replica_id}"))
        .shared_async(SharedAsyncProcesses::new(spec))
        .shutdown_wait_limit(Duration::from_secs(120));
    let scheduler = Scheduler::new().check_interval(Duration::from_secs(1));
    let config = Config::new(Database::new(database_url))
        .worker(worker)
        .scheduler(scheduler);
    Client::create(definitions(), config)
}

pub fn create_three_scheduler_nodes(database_url: &str) -> Result<Vec<Client>, InvalidConfig> {
    let mut nodes = Vec::with_capacity(usize::from(SCHEDULER_NODE_COUNT));
    for replica_id in 1..=SCHEDULER_NODE_COUNT {
        nodes.push(create_ha_scheduler_node(database_url, replica_id)?);
    }
    Ok(nodes)
}
