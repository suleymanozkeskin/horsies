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

use crate::broker::contract_breach::ContractBreach;
use crate::broker::error::BrokerError;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::{BinaryReader, TextFormError, TextFormKind};
use perennial_core_model::refusal::RegisteredName;

/// The definition that the ref of a context call names. Its serialized form is
/// a part of the input digest of the call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum RefDefinition {
    Named(String),
    /// The ref was made from an id alone.
    NotKnown,
}

/// The form that the ref of a call names for its workflow run. A client has
/// one ref type for each form, so a ref made from an id alone names it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum ExpectedForm {
    /// The call takes a run of either form.
    Any,
    Graph,
    DurableFunction,
}

impl ExpectedForm {
    /// The form that a ref of the form `named` expects. `None`: the call names
    /// no form. Pure.
    pub(crate) const fn of(named: Option<WorkflowForm>) -> Self {
        match named {
            None => Self::Any,
            Some(WorkflowForm::Graph) => Self::Graph,
            Some(WorkflowForm::DurableFunction) => Self::DurableFunction,
        }
    }

    /// Whether the call takes a run of the form `found`. Pure.
    pub(crate) const fn takes(self, found: WorkflowForm) -> bool {
        match (self, found) {
            (Self::Any, WorkflowForm::Graph | WorkflowForm::DurableFunction)
            | (Self::Graph, WorkflowForm::Graph)
            | (Self::DurableFunction, WorkflowForm::DurableFunction) => true,
            (Self::Graph, WorkflowForm::DurableFunction)
            | (Self::DurableFunction, WorkflowForm::Graph) => false,
        }
    }
}

/// What the ref of a context call names for its workflow run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExpectedWorkflowRun {
    pub definition: RefDefinition,
    pub form: ExpectedForm,
}

/// The bytes of a [`RefDefinition`] and of an [`ExpectedForm`] in a stored
/// call.
const DEFINITION_NOT_KNOWN: u8 = 0;
const DEFINITION_NAMED: u8 = 1;
const FORM_ANY: u8 = 0;
const FORM_GRAPH: u8 = 1;
const FORM_DURABLE_FUNCTION: u8 = 2;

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

    /// A run of the workflow `name`, of the form that the ref names. `None`:
    /// the ref was made from an id alone. Pure.
    pub(crate) fn of_ref(name: Option<&RegisteredName>, form: ExpectedForm) -> Self {
        Self {
            definition: match name {
                Some(name) => RefDefinition::Named(name.as_str().to_owned()),
                None => RefDefinition::NotKnown,
            },
            form,
        }
    }

    /// Writes the bytes of a stored call that [`Self::read`] reads.
    /// `write_text` writes a text with its length.
    ///
    /// Errors: those of `write_text`.
    pub(crate) fn write<E>(
        &self,
        buf: &mut Vec<u8>,
        write_text: impl FnOnce(&mut Vec<u8>, &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        match &self.definition {
            RefDefinition::Named(name) => {
                buf.push(DEFINITION_NAMED);
                write_text(buf, name.as_bytes())?;
            }
            RefDefinition::NotKnown => buf.push(DEFINITION_NOT_KNOWN),
        }
        buf.push(match self.form {
            ExpectedForm::Any => FORM_ANY,
            ExpectedForm::Graph => FORM_GRAPH,
            ExpectedForm::DurableFunction => FORM_DURABLE_FUNCTION,
        });
        Ok(())
    }

    /// Reads the bytes that [`Self::write`] wrote.
    ///
    /// Errors: [`TextFormError::Malformed`] for a flag that no writer gives, a
    /// truncated text, or a name that is no UTF-8.
    pub(crate) fn read(reader: &mut BinaryReader<'_>) -> Result<Self, TextFormError> {
        let malformed = |reason| TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason,
        };
        let definition = match reader.read_u8()? {
            DEFINITION_NOT_KNOWN => RefDefinition::NotKnown,
            DEFINITION_NAMED => RefDefinition::Named(reader.read_string()?),
            _ => return Err(malformed("invalid expected workflow name flag")),
        };
        let form = match reader.read_u8()? {
            FORM_ANY => ExpectedForm::Any,
            FORM_GRAPH => ExpectedForm::Graph,
            FORM_DURABLE_FUNCTION => ExpectedForm::DurableFunction,
            _ => return Err(malformed("invalid expected workflow form")),
        };
        Ok(Self { definition, form })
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
    let found = RegisteredName::new(found.to_owned()).map_err(|cause| {
        ContractBreach::does_not_decode(
            format!("the stored definition name {found:?} of a run"),
            cause,
        )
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
