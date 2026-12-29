//! What the database tests share: the database, and a worker of the
//! `acme` binary.
//!
//! A Rust worker runs every task body in a child that is its own binary in
//! child mode, so a test cannot run a worker in its own process: it starts
//! the `acme` binary, which serves the worker, as the worker.

// Each test binary uses a part of this module.
#![allow(dead_code)]

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use acme_showcase::app::ShowcaseApp;
use acme_showcase::settings::{resolve_database_settings, DatabaseSettings, ACME_URL_VARIABLE};
use acme_showcase::store::{ensure_database, Store};

/// The longest wait for the result of a task or a workflow: the worker
/// starts its children first.
pub const RESULT_WAIT: Duration = Duration::from_secs(90);

/// The pause between two looks at a stopping worker.
const STOP_POLL: Duration = Duration::from_millis(100);

/// The looks at a stopping worker before it is killed: 30 s in all.
const STOP_POLLS: u32 = 300;

/// The looks at a starting worker before it is used.
const START_POLLS: u32 = 300;

/// Panics when [`ACME_URL_VARIABLE`] is not set: a test without its database
/// proves nothing, so it fails. The settings of the app also read a `.env`
/// file and have a default, which can name a database with data to keep.
pub fn require_database_variable() {
    assert!(
        std::env::var(ACME_URL_VARIABLE).is_ok_and(|url| !url.trim().is_empty()),
        "{ACME_URL_VARIABLE} is not set. The tests of the showcase need a PostgreSQL database that \
         can be dropped, for example {ACME_URL_VARIABLE}=postgresql://postgres:postgres@127.0.0.1:5432/acme_test"
    );
}

/// The showcase database and its store. Panics without
/// [`ACME_URL_VARIABLE`].
pub async fn database() -> (DatabaseSettings, Store) {
    require_database_variable();
    let settings = resolve_database_settings().expect("showcase settings");
    ensure_database(&settings).await.expect("showcase database");
    let store = Store::connect(&settings).await.expect("showcase store");
    store.ensure_schema().await.expect("showcase schema");
    (settings, store)
}

/// A worker of the `acme` binary with the Acme profile. Dropping it sends
/// `SIGTERM` and waits for the drain; a worker that has not exited after
/// the bound is killed.
pub struct WorkerProcess {
    child: Child,
}

impl WorkerProcess {
    /// Starts the worker and waits until it reports its registration.
    pub async fn start(showcase: &ShowcaseApp) -> Self {
        // From here on the drop ends the process, also when it does not register.
        let worker = Self {
            child: Command::new(env!("CARGO_BIN_EXE_acme"))
                .args(["worker"])
                .stdin(Stdio::null())
                .spawn()
                .expect("the acme worker starts"),
        };
        for _ in 0..START_POLLS {
            if let Ok(report) = showcase.app.ops().health().await {
                if !report.workers.is_empty() {
                    return worker;
                }
            }
            tokio::time::sleep(STOP_POLL).await;
        }
        panic!(
            "the acme worker did not register within {} s",
            START_POLLS / 10
        );
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        let terminated = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        if !matches!(terminated, Ok(status) if status.success()) {
            let _killed = self.child.kill();
        }
        for _ in 0..STOP_POLLS {
            match self.child.try_wait() {
                Ok(Some(_status)) => return,
                Ok(None) => std::thread::sleep(STOP_POLL),
                Err(_unreadable) => break,
            }
        }
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
    }
}
