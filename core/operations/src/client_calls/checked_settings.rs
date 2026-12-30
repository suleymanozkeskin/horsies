//! The settings of a client after the check: what its calls and its connect read. They
//! hold no code of the app.

use std::sync::Arc;

use crate::client_calls::config::ClientConfig;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::AppDefinitions;

/// The family, the configuration and the definitions of a client that passed every
/// static check.
pub struct CheckedSettings {
    family: ClientFamily,
    config: ClientConfig,
    definitions: Arc<AppDefinitions>,
}

impl CheckedSettings {
    /// The settings of a check that passed. Only
    /// [`CheckedClient`](perennial_core::check::CheckedClient) calls it, whose constructor is
    /// visible to the check only.
    pub fn of_passed_check(
        family: ClientFamily,
        config: ClientConfig,
        definitions: AppDefinitions,
    ) -> Self {
        Self {
            family,
            config,
            definitions: Arc::new(definitions),
        }
    }

    /// The client family.
    pub fn family(&self) -> ClientFamily {
        self.family
    }

    /// The checked configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// The registration data of the app.
    pub fn definitions(&self) -> &Arc<AppDefinitions> {
        &self.definitions
    }
}
