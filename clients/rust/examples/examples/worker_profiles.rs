//! One worker with the three execution classes: isolated children, shared
//! async children and shared thread children. Each task declares its class;
//! a shared class needs a timeout.
//!
//! ```text
//! cargo run -p perennial-examples --example worker_profiles -- worker
//! cargo run -p perennial-examples --example worker_profiles -- demo
//! ```

use std::process::ExitCode;
use std::time::{Duration, Instant};

use perennial::blocking::Attempt as BlockingAttempt;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Client, Definitions, Execution,
    IsolatedProcesses, NoError, PerennialError, SendOutcome, SharedAsyncProcesses,
    SharedProcessSpec, SharedThreadProcesses, StopRequestAnswer, Task, TaskSpec, WaitAnswer,
    Worker,
};
use perennial_examples::{config_with, main_of, DemoFuture};
use serde::{Deserialize, Serialize};

const ISOLATED_CHILDREN: u32 = 1;
const ASYNC_SEATS: u32 = 20;
const THREAD_SEATS: u32 = 4;

/// The codes of `fetch_page`'s own errors.
#[derive(Debug, Clone, PartialEq, PerennialError, Serialize, Deserialize)]
pub enum FetchCode {
    #[perennial(code = "INTERRUPTED")]
    Interrupted,
}

/// One task at a time in its own process: for code that may crash or leak.
pub struct Checksum;

#[perennial::task]
impl BlockingTask for Checksum {
    const NAME: &'static str = "checksum";
    type Input = Vec<u8>;
    type Output = u64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    fn run(_attempt: BlockingAttempt, data: Vec<u8>) -> Result<u64, AttemptStop<NoError>> {
        Ok(data.into_iter().map(u64::from).sum())
    }
}

/// Many runs on one runtime of a child. At `timeout` the run gets the
/// cancel signal, then `cancel_grace` to end.
pub struct FetchPage;

#[perennial::task]
impl Task for FetchPage {
    const NAME: &'static str = "fetch_page";
    type Input = String;
    type Output = usize;
    type Error = FetchCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(10))
            .cancel_grace(Duration::from_millis(500))
    }

    async fn run(attempt: Attempt, path: String) -> Result<usize, AttemptStop<FetchCode>> {
        let started = Instant::now();
        while started.elapsed() < Duration::from_millis(100) {
            match attempt.stop_request() {
                StopRequestAnswer::StopRequested(requested) => {
                    let _ = requested;
                    return Err(FetchCode::Interrupted.into());
                }
                StopRequestAnswer::NoStopRequest => {}
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(path.len())
    }
}

/// Many runs on the thread seats of a child.
pub struct Resize;

#[perennial::task]
impl BlockingTask for Resize {
    const NAME: &'static str = "resize";
    type Input = (u32, u32);
    type Output = u32;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(10))
    }

    fn run(
        _attempt: BlockingAttempt,
        (width, height): (u32, u32),
    ) -> Result<u32, AttemptStop<NoError>> {
        Ok(width / 2 * (height / 2))
    }
}

/// One child of each class.
fn mixed_worker() -> Worker {
    let async_spec = SharedProcessSpec {
        count: 1,
        seats_per_process: ASYNC_SEATS,
        max_drain_time: Duration::from_secs(30),
    };
    let thread_spec = SharedProcessSpec {
        count: 1,
        seats_per_process: THREAD_SEATS,
        max_drain_time: Duration::from_secs(30),
    };
    Worker::new("mixed")
        .isolated(IsolatedProcesses::new(ISOLATED_CHILDREN))
        .shared_async(SharedAsyncProcesses::new(async_spec))
        .shared_thread(SharedThreadProcesses::new(thread_spec))
}

fn definitions() -> Definitions {
    Definitions::new()
        .blocking_task::<Checksum>()
        .task::<FetchPage>()
        .blocking_task::<Resize>()
}

fn build_app() -> Result<Client, String> {
    Client::create(definitions(), config_with(mixed_worker())?).map_err(|error| error.to_string())
}

fn demo(app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let limit = Duration::from_secs(30);
        let sum = send(app, Checksum::call(vec![1, 2, 3])).await?;
        let mut pages = Vec::new();
        for path in ["/", "/docs", "/docs/rust"] {
            pages.push(send(app, FetchPage::call(path.to_owned())).await?);
        }
        let thumbnail = send(app, Resize::call((1920, 1080))).await?;

        match app.wait(&sum, limit).await {
            Ok(WaitAnswer::Completed(value)) => println!("checksum: {value}"),
            Ok(WaitAnswer::StillOpen(_)) => println!("checksum: still open"),
            Err(error) => println!("checksum failed: {error}"),
        }
        for page in &pages {
            match app.wait(page, limit).await {
                Ok(WaitAnswer::Completed(length)) => println!("fetch_page: {length}"),
                Ok(WaitAnswer::StillOpen(_)) => println!("fetch_page: still open"),
                Err(error) => println!("fetch_page failed: {error}"),
            }
        }
        match app.wait(&thumbnail, limit).await {
            Ok(WaitAnswer::Completed(pixels)) => println!("resize: {pixels} pixels"),
            Ok(WaitAnswer::StillOpen(_)) => println!("resize: still open"),
            Err(error) => println!("resize failed: {error}"),
        }
        Ok(())
    })
}

async fn send<In: perennial::Value, T: perennial::Value, E: PerennialError>(
    app: &Client,
    call: perennial::TaskCall<In, T, E>,
) -> Result<perennial::TaskRunRef<In, T, E>, String> {
    match app.send(call).await {
        SendOutcome::Sent(sent) => Ok(sent.run),
        SendOutcome::NotSent(reason) => Err(format!("not sent: {reason:?}")),
        SendOutcome::MaybeSent(maybe) => Err(format!("maybe sent: {maybe:?}")),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match build_app() {
        Ok(app) => main_of(app, demo).await,
        Err(error) => {
            eprintln!("the app config is refused: {error}");
            ExitCode::FAILURE
        }
    }
}
