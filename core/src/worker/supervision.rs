//! Fail-fatal supervision for worker-lifetime service loops.
//!
//! Worker service loops (reaper, worker-state snapshots, scheduler) handle
//! transient database errors internally and exit only when the worker's
//! cancellation token fires — so an early return, panic, or abort indicates a
//! defect. A watchdog per service awaits its `JoinHandle` and escalates any
//! unexpected exit by logging, sending [`ServiceExit`] on `fatal_tx`, and
//! cancelling the worker immediately so no further claims can start.

use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

/// Report of a service loop that died without a shutdown request.
#[derive(Debug)]
pub(crate) struct ServiceExit {
    pub service: &'static str,
    pub reason: String,
}

/// Human-readable reason for a service task's `JoinError`.
fn join_error_reason(error: JoinError) -> String {
    if error.is_panic() {
        let payload = error.into_panic();
        let message = payload
            .downcast_ref::<&'static str>()
            .map(|s| (*s).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "non-string panic payload".to_owned());
        format!("panicked: {message}")
    } else {
        "was aborted".to_owned()
    }
}

/// Why a service task ended with no shutdown request: it returned, panicked
/// (with the panic message), or was aborted.
pub(crate) fn unexpected_end_reason(result: Result<(), JoinError>) -> String {
    match result {
        Ok(()) => "exited without a shutdown request".to_owned(),
        Err(join_error) => join_error_reason(join_error),
    }
}

/// Watch a service loop's `JoinHandle` and escalate an unexpected exit.
///
/// If the handle completes while `cancel` has fired, shutdown was requested
/// and the exit is normal. Otherwise — the loop returned, panicked, or was
/// aborted — the watchdog logs the death, sends a [`ServiceExit`] on
/// `fatal_tx`, and fires `cancel` so the worker stops claiming immediately.
pub(crate) fn spawn_service_watchdog(
    service: &'static str,
    handle: JoinHandle<()>,
    cancel: CancellationToken,
    fatal_tx: mpsc::UnboundedSender<ServiceExit>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let result = handle.await;
        if cancel.is_cancelled() {
            return;
        }
        let reason = unexpected_end_reason(result);
        tracing::error!(
            service,
            reason = %reason,
            "service loop died with the worker still running; stopping worker (fail-fatal)",
        );
        let _ = fatal_tx.send(ServiceExit { service, reason });
        cancel.cancel();
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn watchdog_outcome(
        watchdog: JoinHandle<()>,
        mut fatal_rx: mpsc::UnboundedReceiver<ServiceExit>,
    ) -> Option<ServiceExit> {
        tokio::time::timeout(Duration::from_secs(5), watchdog)
            .await
            .expect("watchdog settles promptly")
            .expect("watchdog does not panic");
        fatal_rx.try_recv().ok()
    }

    #[tokio::test]
    async fn watchdog_escalates_on_static_str_panic() {
        let cancel = CancellationToken::new();
        let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(async { panic!("boom") });

        let watchdog = spawn_service_watchdog("reaper", handle, cancel.clone(), fatal_tx);
        let exit = watchdog_outcome(watchdog, fatal_rx)
            .await
            .expect("panic must escalate");
        assert_eq!(exit.service, "reaper");
        assert!(exit.reason.contains("panicked: boom"), "{}", exit.reason);
        assert!(cancel.is_cancelled());
    }

    #[tokio::test]
    async fn watchdog_escalates_on_owned_string_panic() {
        let cancel = CancellationToken::new();
        let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(async {
            panic!("{}", String::from("formatted panic"));
        });

        let watchdog = spawn_service_watchdog("worker-state", handle, cancel.clone(), fatal_tx);
        let exit = watchdog_outcome(watchdog, fatal_rx)
            .await
            .expect("owned panic must escalate");
        assert_eq!(exit.service, "worker-state");
        assert!(
            exit.reason.contains("panicked: formatted panic"),
            "{}",
            exit.reason
        );
        assert!(cancel.is_cancelled());
    }

    #[tokio::test]
    async fn watchdog_escalates_on_unexpected_return() {
        let cancel = CancellationToken::new();
        let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(async {});

        let watchdog = spawn_service_watchdog("returning", handle, cancel.clone(), fatal_tx);
        let exit = watchdog_outcome(watchdog, fatal_rx)
            .await
            .expect("unexpected return must escalate");
        assert_eq!(exit.service, "returning");
        assert_eq!(exit.reason, "exited without a shutdown request");
        assert!(cancel.is_cancelled());
    }

    #[tokio::test]
    async fn watchdog_escalates_on_aborted_service_loop() {
        let cancel = CancellationToken::new();
        let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
        let loop_cancel = cancel.clone();
        let handle = tokio::spawn(async move {
            loop_cancel.cancelled().await;
        });
        let abort = handle.abort_handle();

        let watchdog = spawn_service_watchdog("reaper", handle, cancel.clone(), fatal_tx);
        tokio::time::sleep(Duration::from_millis(20)).await;
        abort.abort();

        let exit = watchdog_outcome(watchdog, fatal_rx)
            .await
            .expect("aborted loop must escalate");
        assert_eq!(exit.service, "reaper");
        assert_eq!(exit.reason, "was aborted");
        assert!(cancel.is_cancelled());
    }

    #[tokio::test]
    async fn watchdog_silent_on_graceful_shutdown() {
        let cancel = CancellationToken::new();
        let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
        let loop_cancel = cancel.clone();
        let handle = tokio::spawn(async move { loop_cancel.cancelled().await });

        let watchdog = spawn_service_watchdog("graceful", handle, cancel.clone(), fatal_tx);
        cancel.cancel();
        assert!(watchdog_outcome(watchdog, fatal_rx).await.is_none());
    }
}
