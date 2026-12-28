//! A worker that serves at once, with no replay test first. The worker `billing-worker` replays the open runs before
//! it serves, and a database that no worker has served holds no schema to replay against: the first start of a new
//! database is this binary.

use std::process::ExitCode;

use billing::app::create_worker_app;

const EXIT_STOPPED: u8 = 0;
const EXIT_FAILED: u8 = 1;

#[tokio::main]
async fn main() -> ExitCode {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(missing) => {
            eprintln!("DATABASE_URL: {missing}");
            return ExitCode::from(EXIT_FAILED);
        }
    };
    let app = match create_worker_app(&database_url) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid Perennial config of the worker app: {invalid}");
            return ExitCode::from(EXIT_FAILED);
        }
    };
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::from(EXIT_STOPPED)
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::from(EXIT_FAILED)
        }
    }
}
