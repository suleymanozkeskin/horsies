//! The exit times of processes, on the database clock.
//!
//! A scenario compares the exit of a child process with the times that the engine and the ledger write. Both sides must
//! come from one clock, so the watch reads the clock of the database before and after each look at the processes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::task::JoinHandle;
use tokio_postgres::Client;

use crate::harness::running_of;
use crate::ledger;

/// Time between two looks at the watched processes. A shorter time narrows the interval that holds an exit; the order
/// that a scenario asserts holds for any value.
pub const EXIT_POLL: Duration = Duration::from_millis(10);

/// What the watch knows of one process: it ran after `ran_after`; when it ended, it was gone at `gone_by`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Watched {
    StillRuns {
        ran_after: DateTime<Utc>,
    },
    Exited {
        ran_after: DateTime<Utc>,
        gone_by: DateTime<Utc>,
    },
}

/// Watches processes that run when the watch starts, until [`ExitWatch::stop`].
pub struct ExitWatch {
    pids: BTreeSet<u32>,
    stopped: Arc<AtomicBool>,
    looks: JoinHandle<BTreeMap<u32, Watched>>,
}

impl ExitWatch {
    pub async fn start(url: &str, pids: BTreeSet<u32>) -> ExitWatch {
        assert!(!pids.is_empty(), "no process to watch");
        let client = ledger::connect(url).await.expect("the clock of the watch");
        let ran_after = clock(&client).await;
        assert!(
            running_now(&pids).iter().eq(pids.iter()),
            "a process of {pids:?} ended before the watch began"
        );
        let seen = pids
            .iter()
            .map(|pid| (*pid, Watched::StillRuns { ran_after }))
            .collect();
        let stopped = Arc::new(AtomicBool::new(false));
        let looks = tokio::spawn(look_until_stopped(client, seen, Arc::clone(&stopped)));
        ExitWatch {
            pids,
            stopped,
            looks,
        }
    }

    /// The watched processes that run now.
    pub fn still_running(&self) -> Vec<u32> {
        running_now(&self.pids)
    }

    /// End the watch with one last look. A look that failed fails here.
    pub async fn stop(self) -> ExitTimes {
        self.stopped.store(true, Ordering::Release);
        match self.looks.await {
            Ok(seen) => ExitTimes { seen },
            Err(error) => panic!("a look at the watched processes failed: {error}"),
        }
    }
}

/// What a watch saw, by process.
#[derive(Debug)]
pub struct ExitTimes {
    seen: BTreeMap<u32, Watched>,
}

impl ExitTimes {
    /// A time at which every watched process was gone.
    pub fn all_gone_by(&self) -> DateTime<Utc> {
        self.seen
            .iter()
            .map(|(pid, watched)| match watched {
                Watched::Exited { gone_by, .. } => *gone_by,
                Watched::StillRuns { ran_after } => {
                    panic!("process {pid} still ran at {ran_after}")
                }
            })
            .max()
            .expect("a watch has at least one process")
    }

    /// The latest time after which a watched process was seen running.
    pub fn last_ran_after(&self) -> DateTime<Utc> {
        self.seen
            .values()
            .map(|watched| match watched {
                Watched::StillRuns { ran_after } | Watched::Exited { ran_after, .. } => *ran_after,
            })
            .max()
            .expect("a watch has at least one process")
    }
}

async fn look_until_stopped(
    client: Client,
    mut seen: BTreeMap<u32, Watched>,
    stopped: Arc<AtomicBool>,
) -> BTreeMap<u32, Watched> {
    loop {
        let is_last = stopped.load(Ordering::Acquire);
        look(&client, &mut seen).await;
        let all_exited = seen
            .values()
            .all(|watched| matches!(watched, Watched::Exited { .. }));
        if is_last || all_exited {
            return seen;
        }
        tokio::time::sleep(EXIT_POLL).await;
    }
}

/// One look at each process that still ran at the look before.
async fn look(client: &Client, seen: &mut BTreeMap<u32, Watched>) {
    let before = clock(client).await;
    let watched: BTreeSet<u32> = seen
        .iter()
        .filter(|(_, watched)| matches!(watched, Watched::StillRuns { .. }))
        .map(|(pid, _)| *pid)
        .collect();
    let running = running_now(&watched);
    let after = clock(client).await;
    for (pid, watched) in seen {
        if let Watched::StillRuns { ran_after } = *watched {
            *watched = if running.contains(pid) {
                Watched::StillRuns { ran_after: before }
            } else {
                Watched::Exited {
                    ran_after,
                    gone_by: after,
                }
            };
        }
    }
}

fn running_now(pids: &BTreeSet<u32>) -> Vec<u32> {
    running_of(pids).expect("the process table")
}

async fn clock(client: &Client) -> DateTime<Utc> {
    client
        .query_one("SELECT clock_timestamp()", &[])
        .await
        .expect("the database clock")
        .get(0)
}
