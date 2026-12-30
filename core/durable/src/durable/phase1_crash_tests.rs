//! A crash of the PostgreSQL server around the commit of phase 1 that does not wait for the
//! disk (`frontier::phase1`).
//!
//! The crash is an immediate stop of the server: its processes end with no checkpoint, so the
//! log that is only in its memory is lost, as with a kill of the server. The next start
//! recovers from the log on the disk.
//!
//! The test needs a server that it may stop, so it makes one, from the PostgreSQL programs in
//! the folder that [`PROGRAMS_VARIABLE`] names. The work runs in a second process of the test
//! program, whose test server is that one: the fixtures take the server from the environment.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use uuid::Uuid;

use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::graph_harness::DurableBodyFuture;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::{connect, SERVER_URL_VARIABLE};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The folder of `initdb` and `pg_ctl` of the PostgreSQL version under test.
const PROGRAMS_VARIABLE: &str = "PERENNIAL_TEST_POSTGRES_PROGRAMS";

/// The folder of the server of this test, for the second process.
const SERVER_FOLDER_VARIABLE: &str = "PERENNIAL_TEST_CRASH_SERVER_FOLDER";

/// The port of the server of this test, for the second process.
const SERVER_PORT_VARIABLE: &str = "PERENNIAL_TEST_CRASH_SERVER_PORT";

/// The name of the test that does the work in the second process.
const WORK: &str = "durable::phase1_crash_tests::the_work_of_the_crash_test";

/// The wake-ups that the test crashes before their first step until one lost its step limit.
///
/// The server writes its log to the disk by itself at least every 10 s
/// ([`Server::start`]). When it does so between the commit of phase 1 and the crash, the
/// limit is not lost, and that round shows nothing. More rounds make this less likely.
const ROUNDS: usize = 3;

/// The longest time from the start of a wake-up to its crash, far above what it needs.
const CRASH_COMES_WITHIN: Duration = Duration::from_secs(60);

/// The longest time that the call of a step gets on a server that is gone.
const CALL_ON_A_DEAD_SERVER: Duration = Duration::from_secs(5);

/// A PostgreSQL server that the test may stop.
#[derive(Clone)]
struct Server {
    programs: PathBuf,
    folder: PathBuf,
    port: u16,
}

impl Server {
    /// A new server on a free port of this machine, which runs.
    fn new(programs: PathBuf) -> Self {
        let port = TcpListener::bind(("127.0.0.1", 0))
            .and_then(|listener| listener.local_addr())
            .expect("a free port")
            .port();
        let folder = std::env::temp_dir().join(format!("perennial_crash_{}", Uuid::new_v4()));
        let server = Self {
            programs,
            folder,
            port,
        };
        let data = server.data();
        server.run(
            "initdb",
            &["--username=postgres", "--auth=trust", "--pgdata", &data],
        );
        server.start();
        server
    }

    /// The server that the first process made.
    fn of_the_environment() -> Option<Self> {
        let folder = PathBuf::from(std::env::var_os(SERVER_FOLDER_VARIABLE)?);
        let port = std::env::var(SERVER_PORT_VARIABLE).expect("the port of the server");
        Some(Self {
            programs: programs_folder(),
            folder,
            port: port.parse().expect("a port number"),
        })
    }

    fn data(&self) -> String {
        path_text(&self.folder.join("data"))
    }

    fn url(&self) -> String {
        format!("postgresql://postgres@127.0.0.1:{}/postgres", self.port)
    }

    /// Starts the server, after a crash with its recovery. A commit waits for the disk unless
    /// its transaction says otherwise. Nothing else writes the log often: no autovacuum, no
    /// standby, and the log writer wakes every 10 s, its longest interval.
    fn start(&self) {
        let options = format!(
            "-p {} -c listen_addresses=127.0.0.1 -c unix_socket_directories='' \
             -c fsync=on -c synchronous_commit=on -c autovacuum=off \
             -c wal_level=minimal -c max_wal_senders=0 -c wal_writer_delay=10s",
            self.port
        );
        let log = path_text(&self.folder.join("server.log"));
        let data = self.data();
        self.run(
            "pg_ctl",
            &[
                "start",
                "--wait",
                "--pgdata",
                &data,
                "--log",
                &log,
                "--options",
                &options,
            ],
        );
    }

    /// Ends the server as a crash does: no checkpoint, and no write of the log.
    fn crash(&self) {
        let data = self.data();
        self.run(
            "pg_ctl",
            &["stop", "--wait", "--mode=immediate", "--pgdata", &data],
        );
    }

    /// Runs a PostgreSQL program to its end. It inherits no output of the test: the server
    /// would hold it open.
    fn run(&self, program: &str, arguments: &[&str]) {
        let status = Command::new(self.programs.join(program))
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap_or_else(|error| panic!("{program} of {:?}: {error}", self.programs));
        assert!(
            status.success(),
            "{program} {arguments:?}: {status}; the log of the server is in {:?}",
            self.folder
        );
    }
}

fn path_text(path: &Path) -> String {
    path.to_str().expect("a path of UTF-8 text").to_owned()
}

/// The folder of the PostgreSQL programs.
///
/// # Panics
///
/// When the variable is not set: the test was asked for by name, so it does not pass.
fn programs_folder() -> PathBuf {
    std::env::var_os(PROGRAMS_VARIABLE)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("set {PROGRAMS_VARIABLE} to the folder of initdb and pg_ctl"))
}

/// What the row of the run and its steps hold.
#[derive(Debug, PartialEq, Eq)]
struct Stored {
    step_limit: Option<i16>,
    steps: i64,
}

async fn stored(url: &str, run: Uuid) -> Stored {
    let row = connect(url)
        .await
        .query_one(
            "SELECT r.segment_step_limit, \
                    (SELECT count(*) FROM perennial.perennial_workflow_run_steps s \
                     WHERE s.workflow_run_id = r.id) \
             FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the run");
    Stored {
        step_limit: row.get(0),
        steps: row.get(1),
    }
}

/// Runs the wake-up `begun` with `body` until `crashed` says that the server is gone, and
/// drops it there, as a worker that ends with its server. `body` never ends.
async fn wake_up_until<F>(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    crashed: oneshot::Receiver<()>,
    body: F,
) where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let pool = Arc::new(session_core_pool_for_test_url(fx.db.url(), 4));
    let options = long_wake_up(fx);
    let wake_up = run_durable_wake_up(Arc::clone(&pool), StatementLog::Off, begun, &options, body);
    let until_the_crash = async {
        tokio::select! {
            ended = wake_up => panic!("the wake-up ended before the crash: {:?}", ended.map(|r| r.outcome)),
            told = crashed => told.expect("the body tells of its crash"),
        }
    };
    tokio::time::timeout(CRASH_COMES_WITHIN, until_the_crash)
        .await
        .expect("the crash comes");
    pool.close();
}

/// Crashes the server after phase 1 and before the first step, then calls the step. Gives
/// whether the body of that step ran.
async fn crash_before_the_first_step(
    fx: &DurableFixture,
    server: &Server,
    begun: &BegunWakeUp,
) -> bool {
    let step_ran = Arc::new(AtomicBool::new(false));
    let (ran, server) = (Arc::clone(&step_ran), server.clone());
    let (tell, crashed) = oneshot::channel();
    wake_up_until(fx, begun, crashed, move |ctx| {
        Box::pin(async move {
            server.crash();
            let call = ctx.inline_step(
                "work.inline",
                b"{}".to_vec(),
                InlineStepConfig::default(),
                &[],
                |_input| {
                    ran.store(true, Ordering::SeqCst);
                    async { Ok(b"null".to_vec()) }
                },
            );
            let _no_answer = tokio::time::timeout(CALL_ON_A_DEAD_SERVER, call).await;
            tell.send(()).expect("the test waits for the crash");
            std::future::pending().await
        })
    })
    .await;
    step_ran.load(Ordering::SeqCst)
}

/// Crashes the server in the body of the first step: the start of the step has committed.
async fn crash_in_the_first_step(fx: &DurableFixture, server: &Server, begun: &BegunWakeUp) {
    let server = server.clone();
    let (tell, crashed) = oneshot::channel();
    let mut tell = Some(tell);
    wake_up_until(fx, begun, crashed, move |ctx| {
        Box::pin(async move {
            let _never_ends = ctx
                .inline_step(
                    "work.inline",
                    b"{}".to_vec(),
                    InlineStepConfig::default(),
                    &[],
                    |_input| {
                        server.crash();
                        let tell = tell.take().expect("the step runs once");
                        tell.send(()).expect("the test waits for the crash");
                        std::future::pending()
                    },
                )
                .await;
            std::future::pending().await
        })
    })
    .await;
}

/// The step limit that a crash loses was seen by no step, and a step that is there after a
/// crash has its limit.
#[test]
#[ignore = "needs PERENNIAL_TEST_POSTGRES_PROGRAMS, the folder of initdb and pg_ctl; run by name"]
fn a_crash_of_the_server_leaves_no_step_without_its_step_limit() {
    let server = Server::new(programs_folder());
    let run = Command::new(std::env::current_exe().expect("the test program"))
        .args([WORK, "--exact", "--nocapture"])
        .env(SERVER_URL_VARIABLE, server.url())
        .env(SERVER_FOLDER_VARIABLE, &server.folder)
        .env(SERVER_PORT_VARIABLE, server.port.to_string())
        .output()
        .expect("the second process runs");
    let report = format!(
        "{}{}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );
    assert!(
        run.status.success() && report.contains("THE CRASHES CAME"),
        "{:?}; the log of the server is in {:?}: {report}",
        run.status,
        server.folder
    );
    server.crash();
    std::fs::remove_dir_all(&server.folder).expect("remove the folder of the server");
}

/// The work of [`a_crash_of_the_server_leaves_no_step_without_its_step_limit`], in its second
/// process. In every other process it returns at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_work_of_the_crash_test() {
    let Some(server) = Server::of_the_environment() else {
        return;
    };
    let lost = Stored {
        step_limit: None,
        steps: 0,
    };
    let mut round = 0;
    loop {
        round += 1;
        assert!(
            round <= ROUNDS,
            "no crash lost a step limit in {ROUNDS} rounds"
        );
        // The connections of a fixture end with the server, so each round makes its own.
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

        let step_ran = crash_before_the_first_step(&fx, &server, &begun).await;
        server.start();
        assert!(!step_ran, "a step ran with no server");
        let after_the_crash = stored(fx.db.url(), run).await;
        eprintln!("round {round}: {after_the_crash:?} after the crash before the first step");
        if after_the_crash != lost {
            assert_eq!(after_the_crash.steps, 0, "no step was recorded");
            continue;
        }

        crash_in_the_first_step(&fx, &server, &begun).await;
        server.start();
        let with_a_step = stored(fx.db.url(), run).await;
        eprintln!("round {round}: {with_a_step:?} after the crash in the first step");
        let declared = i16::try_from(long_wake_up(&fx).max_steps_per_segment)
            .expect("the declared step limit fits int2");
        assert_eq!(
            with_a_step,
            Stored {
                step_limit: Some(declared),
                steps: 1
            }
        );
        eprintln!("THE CRASHES CAME");
        return;
    }
}
