//! The steps of the life: the served client, then the test runtime.

mod operations;
mod runtime;
#[cfg(feature = "web")]
mod web;

use std::sync::Arc;

use perennial_core::check::{check_client, ClientInputs, InvalidConfig};
use perennial_core::client::{CancellationToken, ClientCore, ClientFamily, WorkerChoice};
use perennial_core::host::{child_command, AppCode, ChildApp};
use perennial_core::operations::wire::scalars::LengthRefused;
use perennial_core::operations::wire::scalars::{IntegerOutsideRange, UserJsonRefused};
use perennial_core::refusal::Refusal;
use perennial_core::testing::TestRuntimeError;
use perennial_outside_client::{
    app_code_parts, child_app, client_config, definitions, worker_settings, OutsideAppRefused,
};

use crate::test_server::{ServerFailure, TestServer};

/// Why the life failed.
#[derive(Debug, thiserror::Error)]
pub enum LifeFailure {
    #[error("{0}")]
    Server(#[from] ServerFailure),
    #[error("{0}")]
    App(#[from] OutsideAppRefused),
    #[error("the program path of the child is not read: {0}")]
    ChildProgram(std::io::Error),
    #[error("the check refused the client: {}", problems_text(.0))]
    Invalid(InvalidConfig),
    #[error("{step} was refused: {:?} ({})", .refusal.code(), .refusal.detail.as_str())]
    Refused {
        step: &'static str,
        refusal: Box<Refusal>,
    },
    #[error("{step} answered {found}")]
    Unexpected { step: &'static str, found: String },
    #[error("the test runtime failed at {step}: {cause}")]
    TestRuntime { step: &'static str, cause: String },
    #[error("the serve task ended without an answer: {0}")]
    ServeTask(String),
    #[error("{step} ended without an answer: {cause}")]
    StepPanicked { step: &'static str, cause: String },
    #[error("an integer of a call is refused at its constructor: {0}")]
    Integer(#[from] IntegerOutsideRange),
    #[error("a user value of a call is refused at its constructor: {0}")]
    UserValue(#[from] UserJsonRefused),
    #[error("the bound of a wait is refused at its constructor: {0}")]
    Wait(#[from] LengthRefused),
}

impl LifeFailure {
    /// The failure of `step` that answered `found`.
    pub fn unexpected(step: &'static str, found: &impl std::fmt::Debug) -> Self {
        Self::Unexpected {
            step,
            found: format!("{found:?}"),
        }
    }

    /// The failure of the test runtime at `step`.
    pub fn runtime(step: &'static str, cause: &TestRuntimeError) -> Self {
        Self::TestRuntime {
            step,
            cause: cause.to_string(),
        }
    }
}

/// The code and subject of each problem of `invalid`.
fn problems_text(invalid: &InvalidConfig) -> String {
    invalid
        .problems
        .problems()
        .iter()
        .map(|problem| {
            format!(
                "{:?} {} {}",
                problem.code,
                problem.subject.as_str(),
                problem.detail.as_str()
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// The life on the databases of `PERENNIAL_TEST_DATABASE_URL`: the served
/// client on one database, then the test runtime on another. Each database
/// is dropped after its step, also when the step failed.
///
/// Errors: the first failure.
pub async fn run_life() -> Result<(), LifeFailure> {
    let server = TestServer::from_environment()?;
    let served_url = server.create("life").await?;
    let served = in_own_task(
        "the served life",
        async move { serve_life(&served_url).await },
    )
    .await;
    let dropped = server.drop("life").await;
    served?;
    dropped?;
    println!("the served client ran its life");
    let runtime_url = server.create("runtime").await?;
    let tested = in_own_task("the test runtime life", async move {
        runtime::runtime_life(&runtime_url).await
    })
    .await;
    let dropped = server.drop("runtime").await;
    tested?;
    dropped?;
    println!("the test runtime ran the same app");
    Ok(())
}

/// Runs `step` on a task of its own, so that a panic of the core (a
/// `PerennialDefect`) ends the step and not the life: the life still drops its
/// databases.
///
/// Errors: the failure of the step, or [`LifeFailure::StepPanicked`].
async fn in_own_task<F>(name: &'static str, step: F) -> Result<(), LifeFailure>
where
    F: std::future::Future<Output = Result<(), LifeFailure>> + Send + 'static,
{
    match tokio::spawn(step).await {
        Ok(ended) => ended,
        Err(join) => Err(LifeFailure::StepPanicked {
            step: name,
            cause: join.to_string(),
        }),
    }
}

/// The checked and created client on `url` with `worker`.
///
/// Errors: the refusal of the app or of the check.
pub fn created_client(url: &str, worker: WorkerChoice) -> Result<ClientCore, LifeFailure> {
    let inputs = ClientInputs {
        family: ClientFamily::Rust,
        config: client_config(url, worker),
        definitions: definitions(),
        code: AppCode::new(app_code_parts()?),
        host_problems: Vec::new(),
        blueprints: Vec::new(),
        body_scans: Vec::new(),
        record_unions: Vec::new(),
    };
    let checked = check_client(inputs).map_err(LifeFailure::Invalid)?;
    Ok(ClientCore::create(checked))
}

/// The database URL of the client of a child: that client only names the app
/// that this program serves, and no call of it connects.
const URL_OF_THE_CHILD_CLIENT: &str = "postgresql://nobody@127.0.0.1:1/not_connected";

/// The app of the child program: its code, and the app that the client of
/// this program serves.
///
/// Errors: the refusal of the app or of the check, and no path of this
/// program.
pub fn app_of_child() -> Result<ChildApp, LifeFailure> {
    let child = child_command().map_err(LifeFailure::ChildProgram)?;
    let client = created_client(
        URL_OF_THE_CHILD_CLIENT,
        WorkerChoice::Worker(Box::new(worker_settings(&child))),
    )?;
    Ok(child_app(client.served_app())?)
}

/// The served life: the client serves its worker with a child of this
/// program, runs its operations and the web request, stops the worker and
/// closes.
///
/// Errors: the first failure; the worker is stopped and the client closed
/// first.
async fn serve_life(url: &str) -> Result<(), LifeFailure> {
    let child = child_command().map_err(LifeFailure::ChildProgram)?;
    let client = Arc::new(created_client(
        url,
        WorkerChoice::Worker(Box::new(worker_settings(&child))),
    )?);
    let stop = CancellationToken::new();
    let serving = tokio::spawn({
        let client = Arc::clone(&client);
        let stop = stop.clone();
        async move { client.serve(stop).await }
    });
    let operations = operations::served_operations(&client).await;
    #[cfg(feature = "web")]
    let answered = web::one_request(&client).await;
    stop.cancel();
    let served = serving.await;
    let _closed = client.close().await;
    operations?;
    #[cfg(feature = "web")]
    answered?;
    match served {
        Ok(Ok(stopped)) => {
            println!("the worker stopped: {:?}", stopped.cause);
            Ok(())
        }
        Ok(Err(refusal)) => Err(LifeFailure::Refused {
            step: "serve",
            refusal: Box::new(refusal),
        }),
        Err(join) => Err(LifeFailure::ServeTask(join.to_string())),
    }
}
