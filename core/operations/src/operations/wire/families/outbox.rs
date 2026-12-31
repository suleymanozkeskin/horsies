//! The install of the outbox of a separate app database on the wire
//! (`ops.install_outbox`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::ops::install_outbox::InstallOutbox;
use crate::operations::ops::OutboxInstallAnswer;
use crate::operations::wire::operation::{
    BuildContext, BuildFailure, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use perennial_core_model::core::config::app_databases::APP_DATABASE_NAME_MAX_BYTES;
use perennial_core_model::refusal::{CallField, SubjectTarget};
use perennial_core_model::wire::scalars::Text;
use perennial_core_model::{wire_request, wire_union_rw};

/// The members of an `install_outbox` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallOutboxRequest {
    pub database: Text<APP_DATABASE_NAME_MAX_BYTES>,
}

wire_request!(InstallOutboxRequest {
    database: Text<APP_DATABASE_NAME_MAX_BYTES> => CallField::Database,
});

wire_union_rw!(OutboxInstallAnswer, "kind", {
    OutboxInstallAnswer::Installed => "installed" {} => OutboxInstallAnswer::Installed,
    OutboxInstallAnswer::AlreadyCurrent => "already_current" {} => OutboxInstallAnswer::AlreadyCurrent,
});

impl WireOperation for InstallOutbox {
    const NAME: &'static str = "install_outbox";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = InstallOutboxRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// The call resolves the declared separate app database of the client.
    fn build<'a>(
        request: InstallOutboxRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        let operation = InstallOutbox::of_client(context.settings(), request.database.as_str())
            .map_err(BuildFailure::Failed);
        Box::pin(std::future::ready(operation))
    }
}

crate::wire_family!(InstallOutbox);
