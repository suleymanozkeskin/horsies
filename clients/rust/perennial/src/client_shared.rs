//! What a client and its sub-surfaces share. The module is private and the crate root does not export its type, so no
//! program names it. The type is `pub`, because the sealed supertraits of the public traits take it.

use std::fmt;
use std::sync::Arc;

use crate::client::{HostState, LogFormat};
use crate::link::Link;
use crate::registry::{CallSpecs, Registry};

/// What a client and its sub-surfaces share: the link to the core, the definitions and the host state.
pub struct ClientShared {
    pub(crate) link: Link,
    pub(crate) registry: Arc<Registry>,
    pub(crate) specs: Arc<CallSpecs>,
    pub(crate) host: Arc<HostState>,
    /// The log format of the client's telemetry settings. The worker
    /// installs the core log subscriber with this format when it serves.
    pub(crate) logs: LogFormat,
}

impl fmt::Debug for ClientShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClientShared")
    }
}
