//! The child processes of an idle Rust worker use almost no CPU time while they wait for frames.

use std::collections::BTreeMap;
use std::fs;
use std::process::Command;
use std::time::Duration;

use perennial::{BlockingTask, Task};
use perennial_test_worker::harness::{Must, Suite, succeeded};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::second_set::{QuickShared, QuickThread};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);
const IDLE_SECONDS: u64 = 6;
const CPU_BOUND_SECONDS: f64 = 0.3;

/// The descendants of `root`, found with `pgrep -P`.
fn descendants(root: u32) -> Vec<u32> {
    let mut all = Vec::new();
    let mut frontier = vec![root];
    while let Some(parent) = frontier.pop() {
        let output = Command::new("pgrep")
            .arg("-P")
            .arg(parent.to_string())
            .output()
            .expect("run pgrep");
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            if let Ok(pid) = line.trim().parse::<u32>() {
                all.push(pid);
                frontier.push(pid);
            }
        }
    }
    all
}

/// The user and system CPU time of `pid` in clock ticks, from `/proc/<pid>/stat`.
fn cpu_ticks(pid: u32) -> u64 {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))
        .unwrap_or_else(|error| panic!("read /proc/{pid}/stat: {error}"));
    let after_name = stat
        .rfind(')')
        .map(|index| index + 2)
        .unwrap_or_else(|| panic!("the stat line of {pid} has no name end: {stat:?}"));
    let fields: Vec<&str> = stat[after_name..].split_whitespace().collect();
    let utime: u64 = fields[11]
        .parse()
        .unwrap_or_else(|error| panic!("parse utime of {pid}: {error}"));
    let stime: u64 = fields[12]
        .parse()
        .unwrap_or_else(|error| panic!("parse stime of {pid}: {error}"));
    utime + stime
}

fn clock_ticks_per_second() -> f64 {
    let output = Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .expect("run getconf CLK_TCK");
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse::<f64>()
        .expect("parse CLK_TCK")
}

#[tokio::test]
#[serial]
async fn the_child_processes_of_an_idle_worker_use_almost_no_cpu_time_while_they_wait_for_frames() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let worker = suite.worker(Profile::SplitAll1x4).await;

    let shared = suite
        .app
        .send(QuickShared::call(1))
        .await
        .must("send e2e_quick_shared");
    assert_eq!(succeeded(&suite.app, &shared.run, RESULT_WAIT).await, 2);
    let thread = suite
        .app
        .send(QuickThread::call(1))
        .await
        .must("send e2e_quick_thread");
    assert_eq!(succeeded(&suite.app, &thread.run, RESULT_WAIT).await, 2);

    tokio::time::sleep(Duration::from_secs(1)).await;
    let children = descendants(worker.pid());
    assert!(!children.is_empty(), "the worker has no child process");
    let before: BTreeMap<u32, u64> = children.iter().map(|pid| (*pid, cpu_ticks(*pid))).collect();
    tokio::time::sleep(Duration::from_secs(IDLE_SECONDS)).await;
    let ticks = clock_ticks_per_second();
    let mut used = Vec::new();
    for pid in &children {
        let after = cpu_ticks(*pid);
        let seconds = (after - before[pid]) as f64 / ticks;
        used.push((*pid, seconds));
    }
    assert!(
        used.iter().all(|(_, seconds)| *seconds < CPU_BOUND_SECONDS),
        "CPU seconds of each idle child in {IDLE_SECONDS}s: {used:?}"
    );
}
