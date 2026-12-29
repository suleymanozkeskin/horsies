//! In-process logs that the palette bodies fill and the observer reads.

use std::sync::{Mutex, OnceLock};

#[derive(Debug, Clone)]
pub struct ReadRecord {
    pub path: String,
    pub position: i64,
    pub kind: String,
    pub answer: String,
}

#[derive(Debug, Clone)]
pub struct SendRecord {
    pub sender: String,
    pub work_path: String,
    pub task_name: String,
    pub run_id: String,
}

#[derive(Debug, Clone)]
pub struct StartRecord {
    pub sender: String,
    pub child_path: String,
}

#[derive(Debug, Clone)]
pub struct HookRecord {
    pub path: String,
    pub subject: String,
    pub run_id: String,
}

#[derive(Debug, Default)]
pub struct Logs {
    pub reads: Vec<ReadRecord>,
    pub sends: Vec<SendRecord>,
    pub starts: Vec<StartRecord>,
    pub hooks: Vec<HookRecord>,
}

fn logs() -> &'static Mutex<Logs> {
    static LOGS: OnceLock<Mutex<Logs>> = OnceLock::new();
    LOGS.get_or_init(|| Mutex::new(Logs::default()))
}

pub fn with_logs<T>(work: impl FnOnce(&mut Logs) -> T) -> T {
    let mut guard = logs().lock().expect("the log mutex");
    work(&mut guard)
}

pub fn clear() {
    with_logs(|logs| {
        logs.reads.clear();
        logs.sends.clear();
        logs.starts.clear();
        logs.hooks.clear();
    });
}

pub fn snapshots() -> (
    Vec<ReadRecord>,
    Vec<SendRecord>,
    Vec<StartRecord>,
    Vec<HookRecord>,
) {
    with_logs(|logs| {
        (
            logs.reads.clone(),
            logs.sends.clone(),
            logs.starts.clone(),
            logs.hooks.clone(),
        )
    })
}
