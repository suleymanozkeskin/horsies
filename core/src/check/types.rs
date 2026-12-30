//! The types of a check: its problems, its answers and its inputs.
//!
//! A check reports closed [`CheckProblemCode`]s, each as a [`CheckProblem`].
//! `create` and `check` answer [`InvalidConfig`] or [`CheckPassed`];
//! `ops.check_live` answers [`LiveCheckProblems`]. A client is created only
//! from inputs that passed the check: [`CheckedClient`] has no public
//! constructor.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::check::blueprint::BuiltBlueprint;
use crate::client::{ClientConfig, ClientConfigData, ConfigSites};
use perennial_core_durable::host::AppCode;
use perennial_core_model::check_words::client_problem::ClientCheckProblem;
use perennial_core_model::check_words::declared::DeclaredDefinitions;
use perennial_core_model::check_words::inputs::{DurableBodyScan, RecordUnionDeclaration};
pub use perennial_core_model::check_words::problem::{
    CheckPassed, CheckProblem, CheckSeverity, CheckText, DefinitionSite, InvalidConfig,
    LiveCheckProblems, NoSourceCause, NoSourceLocation, OmittedProblems, ProblemList,
    ProblemListRefused, ProblemLocation, SourceLocation, SourceLocationRefused,
    CHECK_PROBLEM_LIST_MAXIMUM, CHECK_REMEDY_MAXIMUM_BYTES, CHECK_TEXT_MAXIMUM_BYTES,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_operations::client_calls::checked_settings::CheckedSettings;

/// What a client gives to `create`.
pub struct ClientInputs {
    pub family: ClientFamily,
    pub config: ClientConfigData,
    /// The definitions as the client declares them; the check builds the
    /// definitions that registration reads.
    pub definitions: DeclaredDefinitions,
    pub code: AppCode,
    /// The problems of the checks that only the host can run. A problem of
    /// severity `Finding` does not stop `create`; `check` reports it.
    pub host_problems: Vec<ClientCheckProblem>,
    /// The graphs that the builders gave for their check inputs.
    pub blueprints: Vec<BuiltBlueprint>,
    /// The scan of the body of each durable function version.
    pub body_scans: Vec<DurableBodyScan>,
    /// The record unions of the declared types, sent by the client that read them.
    pub record_unions: Vec<RecordUnionDeclaration>,
}

/// Inputs that passed every static check. Only the code of [`crate::check`]
/// builds one, so a client cannot be created from unchecked inputs.
pub struct CheckedClient {
    settings: CheckedSettings,
    app: CheckedApp,
}

/// The code of an app that passed every static check, and what the check read of its
/// declaration.
pub struct CheckedApp {
    /// The host code of the app.
    pub(crate) code: Arc<AppCode>,
    /// The declared definitions of the build, with their sites.
    pub(crate) declared: Arc<DeclaredDefinitions>,
    /// The sites of the configuration parts of the build.
    pub(crate) config_sites: ConfigSites,
    /// The findings of the check of the config.
    pub(crate) config_findings: Vec<CheckProblem>,
}

impl CheckedClient {
    /// The checked inputs. Visible to the check only.
    pub(in crate::check) fn new(
        family: ClientFamily,
        config: ClientConfig,
        definitions: AppDefinitions,
        code: AppCode,
        declared: DeclaredDefinitions,
        config_sites: ConfigSites,
        config_findings: Vec<CheckProblem>,
    ) -> CheckedClient {
        CheckedClient {
            settings: CheckedSettings::of_passed_check(family, config, definitions),
            app: CheckedApp {
                code: Arc::new(code),
                declared: Arc::new(declared),
                config_sites,
                config_findings,
            },
        }
    }

    /// The settings that the calls read, and the code of the app.
    pub(crate) fn into_parts(self) -> (CheckedSettings, CheckedApp) {
        (self.settings, self.app)
    }

    /// Checked inputs for a test that creates a client without the rules of
    /// the check.
    #[cfg(test)]
    pub(crate) fn for_test(
        family: ClientFamily,
        config: ClientConfig,
        definitions: AppDefinitions,
        code: AppCode,
    ) -> CheckedClient {
        let declared = DeclaredDefinitions::widened_for_test(&definitions);
        CheckedClient::new(
            family,
            config,
            definitions,
            code,
            declared,
            ConfigSites::not_captured(),
            Vec::new(),
        )
    }

    /// The findings of the check of the config: each has the severity
    /// [`CheckSeverity::Finding`]. The answer of `create` does not hold them;
    /// the command `check` lists them, and the start of a worker logs them.
    pub fn config_findings(&self) -> &[CheckProblem] {
        &self.app.config_findings
    }

    /// The client family.
    pub fn family(&self) -> ClientFamily {
        self.settings.family()
    }

    /// The checked configuration.
    pub fn config(&self) -> &ClientConfig {
        self.settings.config()
    }

    /// The registration data of the app.
    pub fn definitions(&self) -> &Arc<AppDefinitions> {
        self.settings.definitions()
    }

    /// The host code of the app.
    pub fn code(&self) -> &Arc<AppCode> {
        &self.app.code
    }
}
