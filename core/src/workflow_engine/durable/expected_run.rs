//! What the ref of a context call says about the definition of its run.
//!
//! A ref that a definition or an answer made names the definition. A ref made
//! from an id alone names none. A client has one ref type for each form of a
//! workflow, so a workflow run ref always names a form. The run must fit both:
//! a run of another definition is the recorded refusal
//! `RUN_OF_ANOTHER_DEFINITION` of the call, and the call reads and changes
//! nothing of that run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::Serialize;

use crate::broker::core_rows::RowDecodeError;
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkflowForm;
use crate::operations::reads::ExpectedForm;
use crate::refusal::RegisteredName;

/// The definition that the ref of a context call names. Its serialized form is
/// a part of the input digest of the call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum RefDefinition {
    Named(String),
    /// The ref was made from an id alone.
    NotKnown,
}

/// What the ref of a context call names for its workflow run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExpectedWorkflowRun {
    pub definition: RefDefinition,
    pub form: ExpectedForm,
}

/// Whether a run is a run of the definition that the ref names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DefinitionFit {
    Fits,
    /// The run is a run of `found`: another name, or the other workflow form.
    AnotherDefinition {
        found: RegisteredName,
    },
}

impl RefDefinition {
    /// Compares the name of the ref with `found`, the task of the run.
    ///
    /// Errors: `found` is no registered name.
    pub(crate) fn fit_of_task(&self, found: &str) -> Result<DefinitionFit, BrokerError> {
        if self.takes(found) {
            Ok(DefinitionFit::Fits)
        } else {
            another_definition(found)
        }
    }

    /// Whether the ref names `found` or no definition. Pure.
    fn takes(&self, found: &str) -> bool {
        match self {
            Self::Named(name) => name == found,
            Self::NotKnown => true,
        }
    }
}

impl ExpectedWorkflowRun {
    /// A call that names a run by its place only: a run of each definition and
    /// form fits. Pure.
    pub const fn any() -> Self {
        Self {
            definition: RefDefinition::NotKnown,
            form: ExpectedForm::Any,
        }
    }

    /// A run of the workflow `name`, in each form. Pure.
    pub const fn named(name: String) -> Self {
        Self {
            definition: RefDefinition::Named(name),
            form: ExpectedForm::Any,
        }
    }

    /// Compares the name and the form of the ref with those of the run.
    ///
    /// Errors: `found` is no registered name.
    pub(crate) fn fit(
        &self,
        found: &str,
        found_form: WorkflowForm,
    ) -> Result<DefinitionFit, BrokerError> {
        if self.definition.takes(found) && self.form.takes(found_form) {
            Ok(DefinitionFit::Fits)
        } else {
            another_definition(found)
        }
    }
}

fn another_definition(found: &str) -> Result<DefinitionFit, BrokerError> {
    let found = RegisteredName::new(found.to_owned()).map_err(|cause| RowDecodeError::Shape {
        statement: "durable_expected_run_definition",
        reason: format!("the definition name {found:?} of a run is no registered name: {cause}"),
    })?;
    Ok(DefinitionFit::AnotherDefinition { found })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ref_of(definition: RefDefinition, form: ExpectedForm) -> ExpectedWorkflowRun {
        ExpectedWorkflowRun { definition, form }
    }

    fn found(name: &str) -> DefinitionFit {
        DefinitionFit::AnotherDefinition {
            found: RegisteredName::new(name.to_owned()).expect("a registered name"),
        }
    }

    #[test]
    fn a_ref_with_a_name_takes_a_run_of_that_name_and_form_only() {
        let order = ref_of(
            RefDefinition::Named("order".to_owned()),
            ExpectedForm::DurableFunction,
        );
        let durable = WorkflowForm::DurableFunction;
        assert_eq!(order.fit("order", durable).ok(), Some(DefinitionFit::Fits));
        assert_eq!(order.fit("refund", durable).ok(), Some(found("refund")));
        assert_eq!(
            order.fit("order", WorkflowForm::Graph).ok(),
            Some(found("order"))
        );
    }

    #[test]
    fn a_ref_of_an_id_alone_takes_each_name_of_its_form() {
        let by_id = ref_of(RefDefinition::NotKnown, ExpectedForm::DurableFunction);
        assert_eq!(
            by_id.fit("order", WorkflowForm::DurableFunction).ok(),
            Some(DefinitionFit::Fits)
        );
        assert_eq!(
            by_id.fit("order", WorkflowForm::Graph).ok(),
            Some(found("order"))
        );
        assert_eq!(
            ExpectedWorkflowRun::any()
                .fit("order", WorkflowForm::Graph)
                .ok(),
            Some(DefinitionFit::Fits)
        );
    }

    #[test]
    fn a_task_ref_compares_the_name_of_the_task() {
        let named = RefDefinition::Named("charge".to_owned());
        assert_eq!(named.fit_of_task("charge").ok(), Some(DefinitionFit::Fits));
        assert_eq!(named.fit_of_task("refund").ok(), Some(found("refund")));
        assert_eq!(
            RefDefinition::NotKnown.fit_of_task("refund").ok(),
            Some(DefinitionFit::Fits)
        );
    }

    #[test]
    fn a_stored_name_that_is_no_registered_name_is_an_error() {
        let named = RefDefinition::Named("charge".to_owned());
        assert!(named.fit_of_task("").is_err());
    }
}
