//! Helpers of the acme-billing tests: a live billing worker on a scratch database.

use std::error::Error;
use std::path::Path;

use billing::app::create_api_app;
use perennial_program_test_support::live::LiveApp;

pub type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// The worker that serves at once: the first start of a new database.
const SERVE_ONLY_BINARY: &str = env!("CARGO_BIN_EXE_billing-serve-only");

/// The serve-only billing worker binary, for a test that starts it again on the database of a stopped app.
pub fn serve_only_binary() -> &'static Path {
    Path::new(SERVE_ONLY_BINARY)
}

/// Starts the serve-only billing worker on a new database, and waits until it is visible. The producer client is the
/// sender-only client of the HTTP server.
pub async fn start_billing_worker(label: &str) -> TestResult<LiveApp> {
    let live = LiveApp::start(serve_only_binary(), &[], label, create_api_app).await?;
    Ok(live)
}
