//! Entrypoint for the Rust Tier 1 fault worker, mounted monitoring web app, and control CLI.
//!
//! - `horsies-fault-rust ctl <subcommand> ...`: drives public `Horsies` send
//!   and `monitoring::get_task_detail` APIs against `FAULT_DIRECT_DB_URL` and
//!   prints one JSON document on stdout.
//! - `horsies-fault-rust web-mount [--host 0.0.0.0] [--port 8081]`: mounts
//!   `horsies::web::router(&app, MonitoringConfig::default(), AllowAll)` under
//!   `/monitoring` on an axum server using `SchemaMode::ObserveOnly`.
//! - Any other arguments go directly to `horsies::cli::run(app)`:
//!   `worker --profile fault-worker`, `worker --profile fault-reaper`,
//!   `metrics --metrics-listen HOST:PORT`, and worker child invocations.

use std::process::ExitCode;

use axum::Router;
use horsies::web::{router, AllowAll, MonitoringConfig};
use horsies_fault_worker::{build_app, build_observe_only_app, run_ctl};

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

fn run_web_mount(args: &[String]) -> ExitCode {
    let mut host = "0.0.0.0".to_owned();
    let mut port: u16 = 8081;
    let mut idx = 0usize;
    while idx < args.len() {
        match args[idx].as_str() {
            "--host" if idx + 1 < args.len() => {
                host.clone_from(&args[idx + 1]);
                idx += 2;
            }
            "--port" if idx + 1 < args.len() => {
                match args[idx + 1].parse::<u16>() {
                    Ok(p) => port = p,
                    Err(err) => {
                        eprintln!("horsies-fault-rust web-mount bad --port: {err}");
                        return ExitCode::from(2);
                    }
                }
                idx += 2;
            }
            other => {
                eprintln!("horsies-fault-rust web-mount unknown arg: {other}");
                return ExitCode::from(2);
            }
        }
    }

    let app = match build_observe_only_app(None) {
        Ok(a) => a,
        Err(error) => {
            eprintln!("horsies-fault-rust web-mount build_observe_only_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("horsies-fault-rust web-mount runtime failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    let monitoring = router(&app, MonitoringConfig::default(), AllowAll);
    let host_router = Router::new().nest("/monitoring", monitoring);
    let bind_addr = format!("{host}:{port}");
    let serve_result: Result<(), String> = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(&bind_addr)
            .await
            .map_err(|e| format!("bind {bind_addr} failed: {e}"))?;
        axum::serve(listener, host_router)
            .with_graceful_shutdown(shutdown_signal())
            .await
            .map_err(|e| format!("axum serve failed: {e}"))
    });
    match serve_result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("horsies-fault-rust web-mount failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some((first, rest)) = args.split_first() {
        if first == "web-mount" {
            return run_web_mount(rest);
        }
        if first == "metrics" {
            let app = match build_observe_only_app(None) {
                Ok(a) => a,
                Err(error) => {
                    eprintln!("horsies-fault-rust metrics build_observe_only_app failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            return horsies::cli::run(app);
        }
        if first == "ctl" {
            let direct = std::env::var("FAULT_DIRECT_DB_URL")
                .ok()
                .filter(|s| !s.is_empty());
            let built = match build_app(direct.as_deref()) {
                Ok(b) => b,
                Err(error) => {
                    eprintln!("horsies-fault-rust ctl build_app failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => {
                    eprintln!("horsies-fault-rust ctl runtime failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            return match runtime.block_on(run_ctl(&built, rest)) {
                Ok(value) => {
                    println!("{value}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("horsies-fault-rust ctl failed: {error}");
                    ExitCode::FAILURE
                }
            };
        }
    }

    let built = match build_app(None) {
        Ok(b) => b,
        Err(error) => {
            eprintln!("horsies-fault-rust build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    horsies::cli::run(built.app)
}
