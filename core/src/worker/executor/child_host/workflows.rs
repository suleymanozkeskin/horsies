//! The workflow code of a child app: the durable function bodies that its
//! wake-ups run, by workflow name and version, and the value codec of the
//! app that the workflow engine reads and writes the stored values with.
//!
//! The worker registers the workflow versions of the app's definitions; the
//! child of the same app registers their bodies here. A wake-up of a
//! version whose body the child does not have is a defect of the client
//! (the definitions and the bodies come from one app): the child fails
//! loud.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::core::value_codec::{NoValueCodec, ValueCodec};
use crate::worker::from_manifest::AppCodec;
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult, DurableContext};

/// The future of one run of a durable function body.
pub type DurableBodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// A durable function body: called once per wake-up of its run, with the
/// context of that wake-up. Each call replays the body from its first line.
pub type DurableBody =
    Arc<dyn for<'a> Fn(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send + Sync>;

/// Why a durable function body was not registered.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DurableBodyRefused {
    #[error("durable function '{name}' version {version} has a body already")]
    Duplicate { name: String, version: i16 },
    #[error("durable function '{name}' version {version} is not a version (versions start at 1)")]
    VersionNotPositive { name: String, version: i16 },
}

/// The workflow code of a child app.
pub struct ChildWorkflows {
    codec: AppCodec,
    durable: HashMap<(String, i16), DurableBody>,
}

impl ChildWorkflows {
    /// No workflow code, with the codec `codec`.
    pub fn new(codec: AppCodec) -> Self {
        Self {
            codec,
            durable: HashMap::new(),
        }
    }

    /// The code of an app with no workflows: its values are stored as the
    /// client encoded them.
    pub fn none() -> Self {
        Self::new(AppCodec::PlainValues)
    }

    /// Registers `body` as the durable function `name` version `version`.
    ///
    /// Errors: [`DurableBodyRefused::Duplicate`] when that version has a
    /// body already; [`DurableBodyRefused::VersionNotPositive`] for a
    /// version below 1. Nothing is registered then.
    pub fn register_durable(
        &mut self,
        name: &str,
        version: i16,
        body: DurableBody,
    ) -> Result<(), DurableBodyRefused> {
        if version < 1 {
            return Err(DurableBodyRefused::VersionNotPositive {
                name: name.to_owned(),
                version,
            });
        }
        let key = (name.to_owned(), version);
        if self.durable.contains_key(&key) {
            return Err(DurableBodyRefused::Duplicate {
                name: name.to_owned(),
                version,
            });
        }
        let _absent = self.durable.insert(key, body);
        Ok(())
    }

    /// The body of durable function `name` version `version`.
    ///
    /// # Panics
    ///
    /// When the child has no body for it: the worker registers only the
    /// versions of the app's definitions, and the child of the same app
    /// registers their bodies, so a missing body is a defect of the client.
    pub(super) fn durable_body(&self, name: &str, version: i16) -> DurableBody {
        match self.durable.get(&(name.to_owned(), version)) {
            Some(body) => Arc::clone(body),
            None => panic!(
                "this child has no body for durable function '{name}' version {version}, which \
                 the worker registered: the app gives the worker definitions and the child bodies \
                 that differ"
            ),
        }
    }

    /// The value codec that the workflow engine of the child uses: the
    /// app's codec, or the plain codec for values stored as encoded.
    pub(super) fn engine_codec(&self) -> Arc<dyn ValueCodec> {
        match &self.codec {
            AppCodec::PlainValues => Arc::new(NoValueCodec),
            AppCodec::Codec(codec) => Arc::clone(codec),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completes() -> DurableBody {
        Arc::new(|_ctx: &mut DurableContext| -> DurableBodyFuture<'_> {
            Box::pin(async { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
        })
    }

    /// A body is registered once per name and version; a second body of
    /// the same version and a version below 1 are refused.
    #[test]
    fn a_durable_body_is_registered_once_per_name_and_version() {
        let mut workflows = ChildWorkflows::none();
        assert_eq!(
            workflows.register_durable("app.flows.order", 1, completes()),
            Ok(())
        );
        assert_eq!(
            workflows.register_durable("app.flows.order", 2, completes()),
            Ok(())
        );
        assert_eq!(
            workflows.register_durable("app.flows.order", 1, completes()),
            Err(DurableBodyRefused::Duplicate {
                name: "app.flows.order".to_owned(),
                version: 1,
            })
        );
        assert_eq!(
            workflows.register_durable("app.flows.order", 0, completes()),
            Err(DurableBodyRefused::VersionNotPositive {
                name: "app.flows.order".to_owned(),
                version: 0,
            })
        );
        let _body = workflows.durable_body("app.flows.order", 2);
    }

    /// A wake-up of a version with no body is a defect of the client.
    #[test]
    #[should_panic(expected = "has no body for durable function 'app.flows.order' version 3")]
    fn a_version_with_no_body_fails_loud() {
        let mut workflows = ChildWorkflows::none();
        assert_eq!(
            workflows.register_durable("app.flows.order", 1, completes()),
            Ok(())
        );
        let _body = workflows.durable_body("app.flows.order", 3);
    }
}
