//! Helpers of the tests of `broker::round_trip_ceilings`.

use crate::operations::dispatch;
use crate::operations::operation::CoreOperation;
use perennial_core_model::core::call_site::CallMode;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::connect::{connect_process, ConnectingProcess};
use perennial_core_store::broker::connected::{Connected, ConnectedScope};
use perennial_core_store::broker::round_trip_ceilings::RoundTrips;
use perennial_core_store::test_support::round_trip_ceilings::counted;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// The wait that reads once. A longer wait whose limit passes during its first
/// read reads once more: its last read begins at the limit.
pub(crate) const FIRST_READ_ONLY: Duration = Duration::ZERO;

/// A client scope on the test database, as the app opens it.
pub(crate) async fn connect_plain(url: &str) -> Connected {
    let settings = perennial_core_model::client_settings::app_settings::DatabaseSettings {
        pool_size: 4,
        log_statements: true,
        ..perennial_core_model::client_settings::app_settings::DatabaseSettings::with_defaults(
            perennial_core_model::manifest::core_database_url(url),
        )
    };
    let inputs = perennial_core_store::broker::connect_inputs::ConnectInputs::parse(
        &settings,
        perennial_core_store::broker::PoolProfile::Producer,
    )
    .expect("the settings of the test database parse");
    let connection = connect_process(&inputs, ClientFamily::Rust, ConnectingProcess::App)
        .await
        .expect("an app connects to the migrated test database");
    Connected::new(
        ConnectedScope::Client(Box::new(connection)),
        Arc::new(NoValueCodec),
    )
}

/// Runs `op` as the app does and gives the statements that it sent on the
/// main pool of `on`.
pub(crate) async fn counted_call<O: CoreOperation>(
    on: &Connected,
    op: O,
) -> (RoundTrips, O::Answer) {
    let pools = on.open_pools().expect("the pools of the client");
    let (count, answer) = counted(
        pools.main(),
        dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production),
    )
    .await;
    (count, answer.expect("the call answers"))
}

pub(crate) fn named(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}
