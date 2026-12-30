//! The key horizon of the tests.

/// The app key horizon of the tests' app configs: one day.
pub(crate) const TEST_KEY_HORIZON: crate::core::keys::key_horizon::KeyHorizon =
    match crate::core::keys::key_horizon::KeyHorizon::from_days(1) {
        Ok(horizon) => horizon,
        Err(_) => panic!("one day is a key horizon"),
    };
