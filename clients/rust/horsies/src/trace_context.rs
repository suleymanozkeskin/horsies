//! The trace context of the caller's current OpenTelemetry span, as Python
//! takes it from the active span.
//!
//! The text is one JSON object of texts with sorted keys, as the core stores
//! it; the trace id is the 16 bytes of the current span's trace id. No valid
//! span, or a propagator that writes nothing, gives no trace.

use std::collections::BTreeMap;

use horsies_core::operations::wire::context::request_members::TraceWire as ContextTraceWire;
use horsies_core::operations::wire::families::sends::values::TraceWire as SendTraceWire;
use horsies_core::operations::wire::scalars::Text;
use opentelemetry::Context;
use opentelemetry::global;
use opentelemetry::propagation::Injector;
use opentelemetry::trace::TraceContextExt;
use uuid::Uuid;

use crate::reasons::{CallName, InvalidCall};

/// A carrier map that a propagator writes into, each key as written.
struct CarrierInjector<'a>(&'a mut BTreeMap<String, String>);

impl Injector for CarrierInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let _replaced = self.0.insert(key.to_owned(), value);
    }
}

/// The trace id and carrier text of the caller's current OpenTelemetry span.
struct ActiveTrace {
    trace_id: Uuid,
    carrier: String,
}

fn active_trace() -> Option<ActiveTrace> {
    let context = Context::current();
    let span_context = context.span().span_context().clone();
    if !span_context.is_valid() {
        return None;
    }
    let mut carrier = BTreeMap::new();
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&context, &mut CarrierInjector(&mut carrier));
    });
    if carrier.is_empty() {
        return None;
    }
    let carrier = match serde_json::to_string(&carrier) {
        Ok(text) => text,
        Err(cause) => crate::link::defect(
            "trace context".to_owned(),
            format!("the carrier text does not encode as JSON: {cause}"),
        ),
    };
    Some(ActiveTrace {
        trace_id: Uuid::from_bytes(span_context.trace_id().to_bytes()),
        carrier,
    })
}

fn too_long(call: CallName, field: &str, refused: &impl std::fmt::Display) -> InvalidCall {
    crate::wire::invalid_call(
        call,
        crate::reasons::InvalidCallCode::TextSizeOutOfRange,
        field,
        refused.to_string(),
    )
}

/// The trace of a task send, workflow start or rerun, or `None` when the
/// caller has no active span.
pub(crate) fn send_trace(
    call: CallName,
    field: &str,
) -> Result<Option<SendTraceWire>, InvalidCall> {
    let Some(active) = active_trace() else {
        return Ok(None);
    };
    match SendTraceWire::new(active.trace_id, active.carrier) {
        Ok(trace) => Ok(Some(trace)),
        Err(refused) => Err(too_long(call, field, &refused)),
    }
}

/// The trace of a recorded send or start of a workflow context, or `None`
/// when the caller has no active span.
pub(crate) fn context_trace(
    call: CallName,
    field: &str,
) -> Result<Option<ContextTraceWire>, InvalidCall> {
    let Some(active) = active_trace() else {
        return Ok(None);
    };
    let trace_carrier = match Text::new(active.carrier) {
        Ok(text) => text,
        Err(refused) => return Err(too_long(call, field, &refused)),
    };
    Ok(Some(ContextTraceWire {
        trace_id: active.trace_id,
        trace_carrier,
    }))
}

#[cfg(test)]
mod tests {
    use opentelemetry::propagation::text_map_propagator::FieldIter;
    use opentelemetry::propagation::{Extractor, TextMapPropagator};
    use opentelemetry::trace::noop::NoopTextMapPropagator;
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

    use super::*;

    struct PropagatorReset;

    impl Drop for PropagatorReset {
        fn drop(&mut self) {
            global::set_text_map_propagator(NoopTextMapPropagator::new());
        }
    }

    #[derive(Debug)]
    struct TestPropagator;

    #[derive(Debug)]
    struct HugePropagator;

    static FIELDS: [String; 0] = [];

    impl TextMapPropagator for HugePropagator {
        fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
            let span = cx.span().span_context().clone();
            injector.set(
                "traceparent",
                format!(
                    "00-{}-{}-01{}",
                    span.trace_id(),
                    span.span_id(),
                    "x".repeat(5_000)
                ),
            );
        }

        fn extract_with_context(&self, cx: &Context, _extractor: &dyn Extractor) -> Context {
            cx.clone()
        }

        fn fields(&self) -> FieldIter<'_> {
            FieldIter::new(&FIELDS)
        }
    }

    impl TextMapPropagator for TestPropagator {
        fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
            let span = cx.span().span_context().clone();
            injector.set(
                "traceparent",
                format!("00-{}-{}-01", span.trace_id(), span.span_id()),
            );
        }

        fn extract_with_context(&self, cx: &Context, _extractor: &dyn Extractor) -> Context {
            cx.clone()
        }

        fn fields(&self) -> FieldIter<'_> {
            FieldIter::new(&FIELDS)
        }
    }

    #[test]
    fn the_current_span_gives_its_carrier_text_and_trace_id_and_no_span_gives_none() {
        const TRACE_ID: u128 = 0x0af7_6519_16cd_43dd_8448_eb21_1c80_319c;
        const SPAN_ID: u64 = 0xb7ad_6b71_6920_3331;
        let span_context = SpanContext::new(
            TraceId::from(TRACE_ID),
            SpanId::from(SPAN_ID),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let context = Context::new().with_remote_span_context(span_context);
        let _reset = PropagatorReset;
        global::set_text_map_propagator(TestPropagator);
        let _current = context.clone().attach();
        let trace = send_trace(CallName::Send, "input")
            .expect("the trace is in bounds")
            .expect("the current span gives a trace");
        assert_eq!(trace.trace_id(), Uuid::from_u128(TRACE_ID));
        assert_eq!(
            trace.carrier(),
            r#"{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}"#
        );
        let recorded = context_trace(CallName::Send, "input")
            .expect("the trace is in bounds")
            .expect("the current span gives a trace");
        assert_eq!(recorded.trace_id, Uuid::from_u128(TRACE_ID));
        assert_eq!(
            recorded.trace_carrier.as_str(),
            r#"{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}"#
        );
        drop(_current);
        assert!(
            send_trace(CallName::Send, "input")
                .expect("no bound")
                .is_none()
        );
        assert!(
            context_trace(CallName::Send, "input")
                .expect("no bound")
                .is_none()
        );
        global::set_text_map_propagator(HugePropagator);
        let _huge_current = context.attach();
        assert!(matches!(
            send_trace(CallName::Send, "input"),
            Err(InvalidCall {
                code: crate::reasons::InvalidCallCode::TextSizeOutOfRange,
                ..
            })
        ));
        assert!(matches!(
            context_trace(CallName::Send, "input"),
            Err(InvalidCall {
                code: crate::reasons::InvalidCallCode::TextSizeOutOfRange,
                ..
            })
        ));
        drop(_huge_current);
    }
}
