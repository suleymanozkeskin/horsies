//! Runs one case on the Rust test runtime in a database of its own and gives its observation (or not observed).

use horsies::{TestRuntime, TestRuntimeReason, TestSettings};
use horsies_program_test_support::database::ScratchDatabase;
use serde_json::{Value, json};

use crate::generated::case_model::Case;
use crate::generated::driver::{DriveFailure, drive};
use crate::generated::ledger_gen;
use crate::generated::logs;
use crate::generated::observe::{ObserveFailure, observe};
use crate::generated::palette;

#[derive(Debug)]
pub enum CaseError {
    Database(String),
    Ledger(String),
    Runtime(TestRuntimeReason),
}

impl std::fmt::Display for CaseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CaseError::Database(text) => write!(formatter, "scratch database: {text}"),
            CaseError::Ledger(text) => write!(formatter, "ledger: {text}"),
            CaseError::Runtime(reason) => write!(formatter, "test runtime: {reason:?}"),
        }
    }
}

impl From<TestRuntimeReason> for CaseError {
    fn from(reason: TestRuntimeReason) -> CaseError {
        CaseError::Runtime(reason)
    }
}

fn not_observed(failure: Value) -> Value {
    json!({"not_observed": failure})
}

pub async fn run_case(case: &Case) -> Result<Value, CaseError> {
    logs::clear();
    let database = ScratchDatabase::create("case")
        .await
        .map_err(|cause| CaseError::Database(cause.to_string()))?;
    let url = database.url().to_owned();
    ledger_gen::install(&url)
        .await
        .map_err(|cause| CaseError::Ledger(cause.to_string()))?;
    unsafe {
        std::env::set_var(ledger_gen::DATABASE_URL_VARIABLE, &url);
    }
    let ops = palette::ops(case.mode);
    let definitions = (ops.definitions)();
    let settings = TestSettings::new(url.clone());
    let observation = TestRuntime::run(definitions, settings, async |runtime| {
        let driven = match drive(case, &ops, runtime).await {
            Ok(driven) => driven,
            Err(failure) => {
                let failure: DriveFailure = failure;
                return Ok::<Value, CaseError>(not_observed(failure.json()));
            }
        };
        match observe(case, runtime.app(), &ops, &url, &driven).await {
            Ok(observation) => Ok(observation),
            Err(failure) => {
                let failure: ObserveFailure = failure;
                Ok(not_observed(json!({
                    "kind": "observe_failure",
                    "call": failure.call,
                    "detail": failure.detail,
                })))
            }
        }
    })
    .await?;
    Ok(observation)
}
