//! OpenTelemetry producer metrics using the core metric catalog.
//!
//! Records `perennial.task.sent`, `perennial.task.send.duration`,
//! `perennial.workflow.started`, and `perennial.workflow.start.duration` through the
//! caller's global meter (`opentelemetry::global::meter("perennial")`).

use std::sync::{Arc, PoisonError, RwLock, Weak};
use std::time::{Duration, Instant};

use opentelemetry::metrics::{Counter, Histogram, MeterProvider};
use opentelemetry::{KeyValue, global};
use perennial_core::telemetry::catalog::{COMPACT_BUCKET_BOUNDS, MetricId};
use perennial_core::telemetry::labels::{CallResult, LabelName};

/// The meter provider of the application, as `opentelemetry::global` holds it.
type GlobalMeterProvider = dyn MeterProvider + Send + Sync;

/// Catalog fallback label for a task or workflow name that is not registered.
pub(crate) const UNREGISTERED_NAME: &str = "(unregistered)";

/// Catalog fallback label for a queue name that is not known.
pub(crate) const UNKNOWN_QUEUE: &str = "(unknown)";

/// The catalog text of a `CallResult` label value.
pub(crate) fn call_result_label(result: CallResult) -> &'static str {
    match result {
        CallResult::Ok => "ok",
        CallResult::KeyConflict => "KEY_CONFLICT",
        CallResult::RunLimitFull => "RUN_LIMIT_FULL",
        CallResult::LostReply => "LOST_REPLY",
        CallResult::InvalidCall => "INVALID_CALL",
        CallResult::DeployError => "DEPLOY_ERROR",
        CallResult::TransientError => "TRANSIENT_ERROR",
        CallResult::AttemptLostClaim => "ATTEMPT_LOST_CLAIM",
    }
}

fn compact_bounds_seconds() -> Vec<f64> {
    COMPACT_BUCKET_BOUNDS
        .iter()
        .map(Duration::as_secs_f64)
        .collect()
}

/// The four instruments of a sender, of one meter provider.
struct ProducerInstruments {
    task_sent: Counter<u64>,
    task_send_duration: Histogram<f64>,
    workflow_started: Counter<u64>,
    workflow_start_duration: Histogram<f64>,
}

impl ProducerInstruments {
    fn of(provider: &(dyn MeterProvider + Send + Sync)) -> ProducerInstruments {
        let meter = provider.meter("perennial");
        let counter = |metric: MetricId| {
            let spec = metric.spec();
            meter
                .u64_counter(spec.name)
                .with_unit(spec.unit.symbol())
                .with_description(spec.help)
                .build()
        };
        let histogram = |metric: MetricId| {
            let spec = metric.spec();
            meter
                .f64_histogram(spec.name)
                .with_unit(spec.unit.symbol())
                .with_description(spec.help)
                .with_boundaries(compact_bounds_seconds())
                .build()
        };
        ProducerInstruments {
            task_sent: counter(MetricId::TaskSent),
            task_send_duration: histogram(MetricId::TaskSendDuration),
            workflow_started: counter(MetricId::WorkflowStarted),
            workflow_start_duration: histogram(MetricId::WorkflowStartDuration),
        }
    }

    fn task_send(
        &self,
        task_name: &'static str,
        queue_name: &'static str,
        result: CallResult,
        took: Duration,
    ) {
        self.task_sent.add(
            1,
            &[
                KeyValue::new(LabelName::Task.attribute_key(), task_name),
                KeyValue::new(LabelName::Queue.attribute_key(), queue_name),
                KeyValue::new(LabelName::Result.attribute_key(), call_result_label(result)),
            ],
        );
        self.task_send_duration.record(
            took.as_secs_f64(),
            &[KeyValue::new(LabelName::Queue.attribute_key(), queue_name)],
        );
    }

    fn workflow_start(&self, workflow_name: &'static str, result: CallResult, took: Duration) {
        self.workflow_started.add(
            1,
            &[
                KeyValue::new(LabelName::Workflow.attribute_key(), workflow_name),
                KeyValue::new(LabelName::Result.attribute_key(), call_result_label(result)),
            ],
        );
        self.workflow_start_duration.record(
            took.as_secs_f64(),
            &[KeyValue::new(
                LabelName::Workflow.attribute_key(),
                workflow_name,
            )],
        );
    }
}

/// The instruments of the meter provider that recorded last.
///
/// An application can set its provider after the first send. The instruments of a provider do not follow that change, so
/// a call with another provider builds its own. The link to the provider is weak: a provider that the application
/// replaced ends as it would without this client.
struct InstrumentsOfProvider(RwLock<Option<(Weak<GlobalMeterProvider>, Arc<ProducerInstruments>)>>);

impl InstrumentsOfProvider {
    const fn new() -> InstrumentsOfProvider {
        InstrumentsOfProvider(RwLock::new(None))
    }

    fn instruments(&self, provider: &Arc<GlobalMeterProvider>) -> Arc<ProducerInstruments> {
        let now = Arc::downgrade(provider);
        let held = self.0.read().unwrap_or_else(PoisonError::into_inner);
        if let Some((of, instruments)) = held.as_ref()
            && of.ptr_eq(&now)
        {
            return Arc::clone(instruments);
        }
        drop(held);
        let built = Arc::new(ProducerInstruments::of(provider.as_ref()));
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Some((now, Arc::clone(&built)));
        built
    }
}

static INSTRUMENTS: InstrumentsOfProvider = InstrumentsOfProvider::new();

/// Records one task send (or batch send) and its duration.
pub(crate) fn record_task_send(
    task_name: &'static str,
    queue_name: &'static str,
    result: CallResult,
    started_at: Instant,
) {
    INSTRUMENTS
        .instruments(&global::meter_provider())
        .task_send(task_name, queue_name, result, started_at.elapsed());
}

/// Records one workflow start (or batch start) and its duration.
pub(crate) fn record_workflow_start(
    workflow_name: &'static str,
    result: CallResult,
    started_at: Instant,
) {
    INSTRUMENTS
        .instruments(&global::meter_provider())
        .workflow_start(workflow_name, result, started_at.elapsed());
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use opentelemetry::InstrumentationScope;
    use opentelemetry::metrics::{
        HistogramBuilder, InstrumentBuilder, InstrumentProvider, Meter, SyncInstrument,
    };

    use perennial_core::telemetry::labels::{DeclaredSource, LabelValue, LabelValues, group_texts};

    use super::*;

    #[test]
    fn fallback_constants_and_call_result_labels_match_core_catalog() {
        assert_eq!(UNREGISTERED_NAME, DeclaredSource::TaskNames.fallback());
        assert_eq!(UNREGISTERED_NAME, DeclaredSource::WorkflowNames.fallback());
        assert_eq!(UNKNOWN_QUEUE, DeclaredSource::QueueNames.fallback());

        let LabelValues::Fixed(groups) = CallResult::VALUES else {
            panic!("CallResult::VALUES must be fixed");
        };
        let expected = group_texts(groups);
        let actual: Vec<&'static str> = CallResult::ALL
            .iter()
            .copied()
            .map(call_result_label)
            .collect();
        assert_eq!(actual, expected);
    }

    /// The number of the instruments that a provider built, and of the values that they took.
    #[derive(Default)]
    struct Counts {
        built: AtomicU32,
        recorded: AtomicU32,
    }

    struct CountingMeter(Arc<Counts>);

    struct CountingInstrument(Arc<Counts>);

    impl<T> SyncInstrument<T> for CountingInstrument {
        fn measure(&self, _value: T, _attributes: &[KeyValue]) {
            self.0.recorded.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl CountingMeter {
        fn build(&self) -> Arc<CountingInstrument> {
            self.0.built.fetch_add(1, Ordering::Relaxed);
            Arc::new(CountingInstrument(Arc::clone(&self.0)))
        }
    }

    impl InstrumentProvider for CountingMeter {
        fn u64_counter(&self, _builder: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
            Counter::new(self.build())
        }

        fn f64_histogram(&self, _builder: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
            Histogram::new(self.build())
        }
    }

    struct CountingProvider(Arc<Counts>);

    impl MeterProvider for CountingProvider {
        fn meter_with_scope(&self, _scope: InstrumentationScope) -> Meter {
            Meter::new(Arc::new(CountingMeter(Arc::clone(&self.0))))
        }
    }

    fn provider() -> (Arc<GlobalMeterProvider>, Arc<Counts>) {
        let counts = Arc::new(Counts::default());
        (Arc::new(CountingProvider(Arc::clone(&counts))), counts)
    }

    /// The instruments built and the values recorded so far.
    fn so_far(counts: &Counts) -> (u32, u32) {
        (
            counts.built.load(Ordering::Relaxed),
            counts.recorded.load(Ordering::Relaxed),
        )
    }

    fn send_and_start(held: &InstrumentsOfProvider, provider: &Arc<GlobalMeterProvider>) {
        let took = Duration::from_millis(1);
        held.instruments(provider)
            .task_send("charge", "payments", CallResult::Ok, took);
        held.instruments(provider)
            .workflow_start("order", CallResult::Ok, took);
    }

    #[test]
    fn the_first_call_builds_the_four_instruments_and_each_later_call_none() {
        let held = InstrumentsOfProvider::new();
        let (provider, counts) = provider();

        send_and_start(&held, &provider);
        assert_eq!(so_far(&counts), (4, 4));

        for _ in 0..100 {
            send_and_start(&held, &provider);
        }
        assert_eq!(so_far(&counts), (4, 404));
    }

    #[test]
    fn a_later_provider_gets_its_own_instruments_and_the_replaced_one_ends() {
        let held = InstrumentsOfProvider::new();
        let (first, of_first) = provider();
        let (second, of_second) = provider();

        send_and_start(&held, &first);
        let link = Arc::downgrade(&first);
        drop(first);
        assert!(
            link.upgrade().is_none(),
            "the client keeps no provider alive"
        );

        send_and_start(&held, &second);
        assert_eq!(so_far(&of_first), (4, 4));
        assert_eq!(so_far(&of_second), (4, 4));
    }
}
