//! Entrypoint for the Rust Tier 1 fault worker, mounted monitoring web UI, metrics server and control CLI.

use std::process::ExitCode;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use perennial::{Client, WebUi, WebUiRequest};
use perennial_fault_worker::{build_client, run_ctl};

#[derive(Clone)]
struct ServerState {
    ui: Arc<WebUi>,
    /// The path under which the server mounts the web UI; empty at the root.
    base_path: &'static str,
}

/// Gives one HTTP request to the web UI and sends its answer. A header that is no text is left out.
async fn handle_request(
    State(state): State<ServerState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let text_header = |(name, value): (&HeaderName, &HeaderValue)| {
        Some((name.to_string(), value.to_str().ok()?.to_owned()))
    };
    let answer = state
        .ui
        .handle(WebUiRequest {
            method: method.to_string(),
            path: uri
                .path_and_query()
                .map_or("/", |text| text.as_str())
                .to_owned(),
            headers: headers.iter().filter_map(text_header).collect(),
            body: body.to_vec(),
            base_path: state.base_path.to_owned(),
        })
        .await;
    let mut response = Response::builder().status(answer.status);
    for (name, value) in answer.headers {
        response = response.header(name, value);
    }
    response
        .body(Body::from(answer.body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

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

async fn serve_ui(
    app: Client,
    ui: Arc<WebUi>,
    addr: &str,
    base_path: &'static str,
) -> Result<(), String> {
    let state = ServerState { ui, base_path };
    let router = Router::new().fallback(handle_request).with_state(state);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("bind {addr} failed: {e}"))?;
    let served = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| format!("axum serve failed: {e}"));
    app.close().await;
    served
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
                        eprintln!("perennial-fault-rust web-mount bad --port: {err}");
                        return ExitCode::from(2);
                    }
                }
                idx += 2;
            }
            other => {
                eprintln!("perennial-fault-rust web-mount unknown arg: {other}");
                return ExitCode::from(2);
            }
        }
    }
    let app = match build_client(None, None) {
        Ok(app) => app,
        Err(error) => {
            eprintln!("perennial-fault-rust web-mount build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let ui = Arc::new(app.ops().web_ui(true));
    let bind_addr = format!("{host}:{port}");
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("perennial-fault-rust web-mount runtime failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve_ui(app, ui, &bind_addr, "/monitoring")) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("perennial-fault-rust web-mount failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run_metrics(args: &[String]) -> ExitCode {
    let mut listen = "0.0.0.0:9102".to_owned();
    let mut idx = 0usize;
    while idx < args.len() {
        match args[idx].as_str() {
            "--metrics-listen" if idx + 1 < args.len() => {
                listen = args[idx + 1].clone();
                idx += 2;
            }
            other => {
                eprintln!("perennial-fault-rust metrics unknown arg: {other}");
                return ExitCode::from(2);
            }
        }
    }
    let app = match build_client(None, None) {
        Ok(app) => app,
        Err(error) => {
            eprintln!("perennial-fault-rust metrics build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let ui = Arc::new(app.ops().web_ui(false));
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("perennial-fault-rust metrics runtime failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve_ui(app, ui, &listen, "")) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("perennial-fault-rust metrics failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run_worker(args: &[String]) -> ExitCode {
    let mut profile = "fault-worker".to_owned();
    let mut idx = 0usize;
    while idx < args.len() {
        match args[idx].as_str() {
            "--profile" if idx + 1 < args.len() => {
                profile = args[idx + 1].clone();
                idx += 2;
            }
            "--metrics-listen" if idx + 1 < args.len() => {
                idx += 2;
            }
            other => {
                eprintln!("perennial-fault-rust worker unknown arg: {other}");
                return ExitCode::from(2);
            }
        }
    }
    let app = match build_client(None, Some(&profile)) {
        Ok(app) => app,
        Err(error) => {
            eprintln!("perennial-fault-rust build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("perennial-fault-rust runtime failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async move {
        let served = app.serve().await;
        match served {
            Ok(stopped) => {
                println!("worker stopped: {}", stopped.cause);
                app.close().await;
                ExitCode::SUCCESS
            }
            Err(reason) => {
                eprintln!("worker not served: {reason:?}");
                app.close().await;
                ExitCode::from(1)
            }
        }
    })
}

fn run_ctl_main(args: &[String]) -> ExitCode {
    let direct = std::env::var("FAULT_DIRECT_DB_URL")
        .ok()
        .filter(|s| !s.is_empty());
    let app = match build_client(direct.as_deref(), None) {
        Ok(app) => app,
        Err(error) => {
            eprintln!("perennial-fault-rust ctl build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("perennial-fault-rust ctl runtime failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async move {
        match run_ctl(&app, args).await {
            Ok(value) => {
                println!("{value}");
                app.close().await;
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("perennial-fault-rust ctl failed: {error}");
                app.close().await;
                ExitCode::FAILURE
            }
        }
    })
}

fn run_child_mode() -> ExitCode {
    let app = match build_client(None, Some("fault-worker")) {
        Ok(app) => app,
        Err(error) => {
            eprintln!("perennial-fault-rust child build_app failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("perennial-fault-rust child runtime failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async move {
        match app.serve().await {
            Ok(stopped) => {
                app.close().await;
                ExitCode::SUCCESS
            }
            Err(reason) => {
                eprintln!("perennial-fault-rust child not served: {reason:?}");
                app.close().await;
                ExitCode::from(1)
            }
        }
    })
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--perennial-child") {
        return run_child_mode();
    }
    if let Some((first, rest)) = args.split_first() {
        match first.as_str() {
            "web-mount" => return run_web_mount(rest),
            "metrics" => return run_metrics(rest),
            "worker" => return run_worker(rest),
            "ctl" => return run_ctl_main(rest),
            other => {
                eprintln!("perennial-fault-rust unknown command: {other}");
                return ExitCode::from(2);
            }
        }
    }
    eprintln!("usage: perennial-fault-rust <worker|web-mount|metrics|ctl> ...");
    ExitCode::from(2)
}
