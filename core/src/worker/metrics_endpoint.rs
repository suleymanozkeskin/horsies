//! The metrics endpoint of a worker, which the `Telemetry` metrics port of
//! its Worker turns on: what the worker holds for it, the `telemetry` column
//! of its snapshot, and the start and the stop of its thread.
//!
//! Without the `metrics-endpoint` feature a worker has no endpoint: the
//! only value is [`WorkerEndpoint::NoMetricsEndpoint`], each point of the
//! claim loop is one branch, and the snapshot shows the endpoint `off`.
//!
//! With an address (`WorkerEndpoint::Listen`, `serve`): the run starts one
//! OS thread with its own current-thread runtime before the boot of the worker,
//! so the probes answer while the worker starts. The thread binds the
//! address and serves `GET /metrics` (the registry of the worker),
//! `GET /livez` and `GET /readyz` (`crate::worker::probes`). A bind that
//! fails does not stop the worker: the worker starts and claims, the thread
//! binds again after the slot backoff, and the snapshot shows the endpoint
//! `down` with the address and the cause. The probes answer only once the
//! address is bound. The thread stops after the stop of the worker drained,
//! so the last scrape sees the attempts of the drain.

use std::future::{poll_fn, Future};
use std::time::Duration;

#[cfg(feature = "metrics-endpoint")]
use std::sync::Arc;

use perennial_core_store::broker::worker_state::TelemetryState;

#[cfg(feature = "metrics-endpoint")]
mod serve;

#[cfg(feature = "metrics-endpoint")]
pub(crate) use serve::ListenEndpoint;

/// The metrics endpoint of a worker. Clones share one endpoint.
#[derive(Clone)]
pub(crate) enum WorkerEndpoint {
    /// No metrics endpoint: no thread, no probe state.
    NoMetricsEndpoint,
    /// The endpoint of the worker metrics port: its address, the registry that
    /// it serves, the probe state and the state of the endpoint.
    #[cfg(feature = "metrics-endpoint")]
    Listen(Arc<ListenEndpoint>),
}

impl WorkerEndpoint {
    /// The endpoint of the setting `setting`, before its start. A build without
    /// the `metrics-endpoint` feature has no endpoint.
    pub(crate) fn of_setting(
        setting: &perennial_core_model::worker_manifest::MetricsEndpoint,
    ) -> Self {
        match setting {
            perennial_core_model::worker_manifest::MetricsEndpoint::NoMetricsEndpoint => {
                Self::NoMetricsEndpoint
            }
            #[cfg(feature = "metrics-endpoint")]
            perennial_core_model::worker_manifest::MetricsEndpoint::ListenAddress {
                host,
                port,
            } => {
                let address = perennial_core_model::core::listen_address::ListenAddress::new(
                    host.clone(),
                    *port,
                );
                Self::Listen(Arc::new(ListenEndpoint::new(address)))
            }
            #[cfg(not(feature = "metrics-endpoint"))]
            perennial_core_model::worker_manifest::MetricsEndpoint::ListenAddress { .. } => {
                Self::NoMetricsEndpoint
            }
        }
    }

    /// Serves `registry` at `GET /metrics` from now on. Call it once.
    pub(crate) fn serve_registry(
        &self,
        #[cfg_attr(not(feature = "metrics-endpoint"), allow(unused_variables))]
        registry: &std::sync::Arc<perennial_core_telemetry::telemetry::registry::Registry>,
    ) {
        match self {
            Self::NoMetricsEndpoint => {}
            #[cfg(feature = "metrics-endpoint")]
            Self::Listen(endpoint) => endpoint.serve_registry(Arc::clone(registry)),
        }
    }

    /// The claim loop turns again within `wait` plus the probe allowance.
    /// One branch with no endpoint.
    pub(crate) fn claim_turn_within(
        &self,
        #[cfg_attr(not(feature = "metrics-endpoint"), allow(unused_variables))] wait: Duration,
    ) {
        match self {
            Self::NoMetricsEndpoint => {}
            #[cfg(feature = "metrics-endpoint")]
            Self::Listen(endpoint) => endpoint.probes().claim_turn_within(wait),
        }
    }

    /// Runs `step`, a step of the claim loop, and sets the deadline of the
    /// next turn each time that the step goes on: at its start, and after each
    /// of its waits. No wait of the step takes longer than `longest_wait`. So a
    /// step of many database steps keeps the loop live however long they take
    /// together, and one of them that passes its bound makes the loop late. The
    /// step is on the heap: the returned future is small.
    pub(crate) fn turning_while<'step, F>(
        &'step self,
        longest_wait: Duration,
        step: F,
    ) -> impl Future<Output = F::Output> + 'step
    where
        F: Future + 'step,
    {
        let mut step = Box::pin(step);
        poll_fn(move |context| {
            self.claim_turn_within(longest_wait);
            step.as_mut().poll(context)
        })
    }

    /// The claim loop starts: the probes read `facts` from now on. `facts`
    /// is built only for an endpoint.
    #[cfg(feature = "metrics-endpoint")]
    pub(crate) fn claiming(&self, facts: impl FnOnce() -> crate::worker::probes::ServingFacts) {
        match self {
            Self::NoMetricsEndpoint => {}
            Self::Listen(endpoint) => endpoint.probes().claiming(facts()),
        }
    }

    /// The worker stops: the claim loop turns no more.
    pub(crate) fn stopping(&self) {
        match self {
            Self::NoMetricsEndpoint => {}
            #[cfg(feature = "metrics-endpoint")]
            Self::Listen(endpoint) => endpoint.probes().stopping(),
        }
    }

    /// The state of the endpoint, as the `telemetry_state` column of the
    /// worker snapshot holds it.
    pub(crate) fn telemetry_state(&self) -> TelemetryState {
        match self {
            Self::NoMetricsEndpoint => TelemetryState::Off,
            #[cfg(feature = "metrics-endpoint")]
            Self::Listen(endpoint) => match endpoint.state() {
                serve::EndpointState::Binding => TelemetryState::Binding,
                serve::EndpointState::Serving { .. } => TelemetryState::Serving,
                serve::EndpointState::Down(_) => TelemetryState::Down,
            },
        }
    }

    /// Start the thread of the endpoint: nothing with no endpoint. Never
    /// fails: a thread that the OS refuses leaves the endpoint down with
    /// its cause, and the worker runs on.
    pub(crate) fn start(&self) -> RunningEndpoint {
        match self {
            Self::NoMetricsEndpoint => RunningEndpoint::NotStarted,
            #[cfg(feature = "metrics-endpoint")]
            Self::Listen(endpoint) => serve::start_endpoint_thread(endpoint),
        }
    }
}

/// The thread of a started endpoint.
pub(crate) enum RunningEndpoint {
    /// No endpoint, or a thread that the OS refused.
    NotStarted,
    #[cfg(feature = "metrics-endpoint")]
    Thread(serve::EndpointThread),
}

impl RunningEndpoint {
    /// Stop the endpoint and wait for its thread, at most the stop bound of
    /// the thread. Never fails; a thread past the bound is left to end with
    /// the process, and the stop logs it.
    pub(crate) async fn stop(self) {
        match self {
            Self::NotStarted => {}
            #[cfg(feature = "metrics-endpoint")]
            Self::Thread(thread) => thread.stop().await,
        }
    }
}
