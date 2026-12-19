//! The definitions of each scenario, one module per program, and what every program shares.
//!
//! Each program offers the same three functions, whatever its seat mode: `definitions(mode)` is the definitions of a
//! worker and of the producer of the scenario; `worker(mode)` is the worker profile; the calls and the typed refs of
//! the program are plain functions of the mode. A body is a static function in Rust, so each seat mode has its own
//! types: an async program for the isolated and the shared async seats (written once, expanded for each of the two),
//! and a blocking program for the thread seats.

/// An async task whose body is the ledger core: it records its start, waits at its gate when it has one, applies its
/// effect under its business key, and gives the result. `key` and `result` are closures over the input.
macro_rules! async_effect_task {
    (
        $struct:ident, name = $name:literal, input = $input:ty, output = $output:ty, body = $body:literal,
        key = $key:expr, result = $result:expr, gate = $gate:expr, spec = $spec:expr $(,)?
    ) => {
        pub struct $struct;

        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = $input;
            type Output = $output;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                $spec
            }

            async fn run(attempt: Attempt, input: $input) -> Result<$output, AttemptStop<NoError>> {
                let key: String = ($key)(&input);
                $crate::programs::common::effect_core($body, &key, &attempt, $gate).await;
                Ok(($result)(input))
            }
        }
    };
}

/// A blocking task whose body is the ledger core (see `async_effect_task`).
macro_rules! blocking_effect_task {
    (
        $struct:ident, name = $name:literal, input = $input:ty, output = $output:ty, body = $body:literal,
        key = $key:expr, result = $result:expr, gate = $gate:expr, spec = $spec:expr $(,)?
    ) => {
        pub struct $struct;

        impl BlockingTask for $struct {
            const NAME: &'static str = $name;
            type Input = $input;
            type Output = $output;
            type Error = NoError;

            fn spec() -> BlockingTaskSpec<Self> {
                $spec
            }

            fn run(
                attempt: blocking::Attempt,
                input: $input,
            ) -> Result<$output, AttemptStop<NoError>> {
                let key: String = ($key)(&input);
                $crate::programs::common::effect_core_blocking($body, &key, &attempt, $gate);
                Ok(($result)(input))
            }
        }
    };
}

pub mod audit;
pub mod common;
pub mod onboarding;
pub mod orders;
pub mod tickets;
pub mod metering;
pub mod catalog_import;
pub mod campaign;
pub mod release_train;
pub mod repricing;
pub mod price_watch;

use horsies::{Client, Config, Database, InvalidConfig};

use crate::selection::{Program, Selection};

/// The client of a worker process: the definitions and the worker profile of the selection, on `database_url`.
pub fn worker_client(selection: Selection, database_url: &str) -> Result<Client, InvalidConfig> {
    let (definitions, worker) = match selection.program {
        Program::Onboarding => (
            onboarding::definitions(selection.mode),
            onboarding::worker(selection.mode),
        ),
        Program::Audit => (
            audit::definitions(selection.mode),
            audit::worker(selection.mode),
        ),
        Program::Orders => (
            orders::definitions(selection.mode),
            orders::worker(selection.mode),
        ),
        Program::Tickets => (
            tickets::definitions(selection.mode),
            tickets::worker(selection.mode),
        ),
        Program::Metering => (
            metering::definitions(selection.mode),
            metering::worker(selection.mode),
        ),
        Program::CatalogImport => (
            catalog_import::definitions(selection.mode),
            catalog_import::worker(selection.mode),
        ),
        Program::Campaign => (
            campaign::definitions(selection.mode),
            campaign::worker(selection.mode),
        ),
        Program::ReleaseTrain => (
            release_train::definitions(selection.mode),
            release_train::worker(selection.mode),
        ),
        Program::Repricing => (
            repricing::definitions(selection.mode),
            repricing::worker(selection.mode),
        ),
        Program::PriceWatch => (
            price_watch::definitions(selection.mode),
            price_watch::worker(selection.mode),
        ),
    };
    Client::create(
        definitions,
        Config::new(Database::new(database_url)).worker(worker),
    )
}
