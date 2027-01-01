//! Every crate that holds code of the core has a logger for its events.
//!
//! An event with no target of its own has its module path as target, and that begins with the name
//! of its crate. An event whose target has no logger is dropped with no error, in every client. So
//! a new crate of the core needs its name in `perennial_core::telemetry::logs`.

use perennial_core_telemetry::telemetry::logs::logger_name;

use crate::core_crates::core_crates;

#[test]
fn the_events_of_every_crate_of_the_core_have_a_logger() {
    for core in core_crates() {
        let library = core.package.replace('-', "_");
        for (module, logger) in [
            ("worker::claim_pass", "perennial.worker"),
            ("a_module_with_no_entry", "perennial.core"),
        ] {
            let target = format!("{library}::{module}");
            assert_eq!(logger_name(&target), Some(logger), "{target}");
        }
    }
}
