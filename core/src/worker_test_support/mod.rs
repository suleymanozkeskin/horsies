//! Fixtures of the tests of this layer, open to the tests of the layers above.
pub(crate) mod hook_attempts;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod notices;
pub(crate) mod reaped_attempts;
pub(crate) mod signals_wait_rule;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod telemetry;
