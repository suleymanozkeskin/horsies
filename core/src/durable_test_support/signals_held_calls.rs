//! Helpers of the tests of `workflow_engine::signals::held_calls_tests`.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::signals::{durable, request};
use perennial_core_db::db::TypedStatement;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, PreparedSignal, SignalSendRequest, SignalSender,
};
use uuid::Uuid;

pub(crate) static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("held_calls_tests_checkout", "SELECT 1", &[]);

pub(crate) fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

pub(crate) fn prepared(req: SignalSendRequest) -> PreparedSignal {
    prepare_signal(req, SignalSender::Caller).expect("valid signal")
}

/// A harness whose workflow class has a higher id than a period class and a
/// forever class: the class of the run is not the lowest.
pub(crate) async fn fixture_with_classes_below() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable("dur.sig").with_signal("approval", 2))
        .with_workflow_class_below(
            perennial_core_model::core::declarations::RetentionKind::Period { days: 7 },
        )
        .with_workflow_class_below(perennial_core_model::core::declarations::RetentionKind::Forever)
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

/// The held signal to a run that the call did not find, for the run `run`.
pub(crate) fn signal_not_yet_located(
    h: &GraphTestHarness,
    run: Uuid,
    holding_class: i16,
) -> PreparedSignal {
    prepared(request(h, run, "dur.sig", "approval", b"\"yes\""))
        .for_run_not_yet_located(holding_class)
}
