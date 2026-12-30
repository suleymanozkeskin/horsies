//! Helpers of the tests of `workflow_engine::port_tests::limit_key_locks`.

use crate::durable_test_support::graph_harness::HarnessConfig;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::defaults::FRONTIER_TARGETS_MAXIMUM;

pub(crate) const KEYED_TASK: &str = "t.tenant";

pub(crate) const LIMIT: &str = "lim.tenant";

pub(crate) const KEY_FIELD: &str = "tenant";

/// The locks that `perennial check --live` counts for one seat that runs a wake-up.
pub(crate) const LOCKS_OF_A_WAKE_UP: usize = FRONTIER_TARGETS_MAXIMUM + 8;

/// The default configuration with [`KEYED_TASK`], whose run limit has one place for each
/// value of the input field [`KEY_FIELD`].
pub(crate) fn config_with_a_keyed_task() -> HarnessConfig {
    let limit = RunLimitDeclaration {
        name: LIMIT.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: Some(KEY_FIELD.to_owned()),
        scope: RunLimitScope::InputField,
    };
    let binding = RunLimitBinding {
        limit_name: LIMIT.to_owned(),
        scope: RunLimitScope::InputField,
    };
    HarnessConfig::default()
        .with_run_limit(limit)
        .with_task(KEYED_TASK, Some(binding))
}
