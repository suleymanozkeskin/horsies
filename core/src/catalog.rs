//! The closed code catalogs of the core, as static data for clients.
//!
//! Each catalog is a code enum with `#[derive(horsies_core_derive::CodeCatalog)]`.
//! The derive records the members, their wire values and their docs.
//! `horsies-codegen` reads [`CODE_CATALOGS`] and renders the enum types of
//! each client, so a code is defined once, here in Rust.
//!
//! Adding a code enum to the clients: derive `CodeCatalog` on it, add
//! it to [`CODE_CATALOGS`], and add a test below that pins its wire values
//! to the enum's own text form. A lifecycle status also marks its terminal
//! variants, and a test pins them to the enum's own terminal rule.
//! [`HorsiesErrorCode`] has no other text form: its `HRS-nnn` text is its catalog
//! value.
//!
//! A member that only a blocking call form gives sets
//! `#[code_catalog(blocking_form_only)]` ([`CallForms::BlockingFormOnly`]).
//! An error class reads the mark through the member of its `code` slot
//! ([`CodeCatalog::member_named`]); the class holds no copy of it.

use crate::core::task::SeatRelayCode;
use crate::monitoring::{
    MonitoringQueryErrorCode, MonitoringQueryRefusalCode, TaskActionErrorCode,
};
use crate::{
    CallerTransactionAfter, ClientFamily, CommandReadErrorCode, ContractCode, DatabaseErrorCode,
    HorsiesErrorCode, InputDisposition, OperationalCode, OutcomeCode, RerunErrorCode,
    RerunInErrorCode, RetrievalCode, SendInRetry, TaskAbsenceReason, TaskAttemptOutcome,
    TaskSendErrorCode, TaskSendInErrorCode, TaskStatus, TransactionNotUsableReason,
    WorkflowHandleErrorCode, WorkflowNodeStatus, WorkflowStartErrorCode, WorkflowStatus,
};

/// What the value of a member of a catalog is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnumValues {
    /// A member is equal to its text, and its text form is the text. A
    /// client renders the type so that a member compares equal to its text.
    EqualText,
    /// A member is a distinct value that is not its text. The text of a
    /// member is its wire value, and a client reads it by name.
    Opaque,
}

/// The call forms of a client that give a code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallForms {
    /// A call of any form can give the code.
    AnyForm,
    /// Only a blocking call form gives the code: a sync call of a Python
    /// client or a blocking call of a Rust client, on a thread that runs an
    /// event loop or a tokio runtime. A client whose calls are all async never
    /// gives it. The variant sets `#[code_catalog(blocking_form_only)]`.
    BlockingFormOnly,
}

/// One member of a catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogMember {
    /// The member name: the variant name in SCREAMING_SNAKE_CASE.
    pub name: &'static str,
    /// The wire value: the member name, unless the variant sets
    /// `#[code_catalog(value = "...")]`.
    pub value: &'static str,
    /// The member doc, from the variant's `///` lines.
    pub doc: &'static str,
    /// The call forms that give this code.
    pub forms: CallForms,
}

/// The terminal members of a catalog, from the `#[code_catalog(terminal)]`
/// variants of its enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalStates {
    /// The catalog is not a lifecycle: no member is terminal, and the type
    /// has no terminal test.
    NotALifecycle,
    /// The catalog is a lifecycle status. The type gets a terminal test
    /// and a constant with these members.
    Lifecycle {
        /// The name of the constant of the terminal members.
        constant: &'static str,
        /// The member names of the terminal members, in declaration
        /// order.
        members: &'static [&'static str],
    },
}

/// One closed code catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodeCatalog {
    /// The module that holds the type.
    pub module: &'static str,
    /// The name of the type.
    pub type_name: &'static str,
    /// What the value of a member is.
    pub values: EnumValues,
    /// The type doc, from the enum's `///` lines.
    pub doc: &'static str,
    /// The members in declaration order.
    pub members: &'static [CatalogMember],
    pub terminal_states: TerminalStates,
}

impl CodeCatalog {
    /// The member whose name is `name`, or `None` when the
    /// catalog has no such member. An error class names its `code` member
    /// this way (`ErrorSlot::CodeMember`). Pure.
    pub fn member_named(&self, name: &str) -> Option<&'static CatalogMember> {
        self.members.iter().find(|member| member.name == name)
    }
}

/// A code enum whose catalog the derive recorded.
pub trait CodeEnum: Sized + 'static {
    /// The catalog of the enum.
    const CATALOG: CodeCatalog;
    /// Every variant, in declaration order, at the index of its member.
    const VARIANTS: &'static [Self];
    /// The wire value of this variant.
    fn wire_value(&self) -> &'static str;
}

/// Every catalog that the clients get, in render order.
pub const CODE_CATALOGS: &[CodeCatalog] = &[
    <DatabaseErrorCode as CodeEnum>::CATALOG,
    <TaskSendErrorCode as CodeEnum>::CATALOG,
    <SeatRelayCode as CodeEnum>::CATALOG,
    <WorkflowStartErrorCode as CodeEnum>::CATALOG,
    <WorkflowHandleErrorCode as CodeEnum>::CATALOG,
    <OperationalCode as CodeEnum>::CATALOG,
    <ContractCode as CodeEnum>::CATALOG,
    <RetrievalCode as CodeEnum>::CATALOG,
    <OutcomeCode as CodeEnum>::CATALOG,
    <TaskStatus as CodeEnum>::CATALOG,
    <TaskAttemptOutcome as CodeEnum>::CATALOG,
    <WorkflowStatus as CodeEnum>::CATALOG,
    <WorkflowNodeStatus as CodeEnum>::CATALOG,
    <MonitoringQueryErrorCode as CodeEnum>::CATALOG,
    <TaskActionErrorCode as CodeEnum>::CATALOG,
    <MonitoringQueryRefusalCode as CodeEnum>::CATALOG,
    <TaskAbsenceReason as CodeEnum>::CATALOG,
    <RerunErrorCode as CodeEnum>::CATALOG,
    <TransactionNotUsableReason as CodeEnum>::CATALOG,
    <CallerTransactionAfter as CodeEnum>::CATALOG,
    <SendInRetry as CodeEnum>::CATALOG,
    <TaskSendInErrorCode as CodeEnum>::CATALOG,
    <CommandReadErrorCode as CodeEnum>::CATALOG,
    <RerunInErrorCode as CodeEnum>::CATALOG,
    <InputDisposition as CodeEnum>::CATALOG,
    <ClientFamily as CodeEnum>::CATALOG,
    <HorsiesErrorCode as CodeEnum>::CATALOG,
];

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::error_catalog::{code_subsets, ErrorCatalog, ErrorClass, ErrorSlot, ERROR_CATALOGS};

    /// The derive's wire values equal the enum's own text form, member by
    /// member and in order.
    fn assert_wire_values<E: CodeEnum>(text_form: impl Fn(&E) -> String) {
        assert_eq!(
            E::VARIANTS.len(),
            E::CATALOG.members.len(),
            "{}",
            E::CATALOG.type_name
        );
        for (variant, member) in E::VARIANTS.iter().zip(E::CATALOG.members) {
            assert_eq!(variant.wire_value(), member.value);
            assert_eq!(text_form(variant), member.value, "{}", E::CATALOG.type_name);
        }
    }

    #[test]
    fn broker_send_start_and_handle_codes_match_their_display() {
        assert_wire_values::<DatabaseErrorCode>(ToString::to_string);
        assert_wire_values::<TaskSendErrorCode>(ToString::to_string);
        assert_wire_values::<WorkflowStartErrorCode>(ToString::to_string);
        assert_wire_values::<WorkflowHandleErrorCode>(ToString::to_string);
    }

    #[test]
    fn built_in_task_codes_match_their_display() {
        assert_wire_values::<OperationalCode>(ToString::to_string);
        assert_wire_values::<ContractCode>(ToString::to_string);
        assert_wire_values::<RetrievalCode>(ToString::to_string);
        assert_wire_values::<OutcomeCode>(ToString::to_string);
    }

    #[test]
    fn statuses_match_their_display() {
        assert_wire_values::<TaskStatus>(ToString::to_string);
        assert_wire_values::<TaskAttemptOutcome>(ToString::to_string);
        assert_wire_values::<WorkflowStatus>(ToString::to_string);
        assert_wire_values::<WorkflowNodeStatus>(ToString::to_string);
    }

    #[test]
    fn monitoring_codes_match_their_serde_form() {
        assert_wire_values::<MonitoringQueryErrorCode>(|code| {
            serde_plain::to_string(code).expect("a unit variant serializes")
        });
        assert_wire_values::<TaskActionErrorCode>(|code| {
            serde_plain::to_string(code).expect("a unit variant serializes")
        });
        assert_wire_values::<MonitoringQueryRefusalCode>(|code| {
            serde_plain::to_string(code).expect("a unit variant serializes")
        });
        assert_eq!(
            MonitoringQueryRefusalCode::InvalidInput.wire_value(),
            "INVALID_INPUT"
        );
    }

    #[test]
    fn seat_relay_codes_match_their_serde_form() {
        assert_wire_values::<SeatRelayCode>(|code| {
            serde_plain::to_string(code).expect("a unit variant serializes")
        });
        // clients/typescript/horsies/src/send/errors.ts. The Python and Rust
        // clients have no seat relay.
        assert_eq!(SeatRelayCode::SeatRelayFull.wire_value(), "SEAT_RELAY_FULL");
        assert_eq!(<SeatRelayCode as CodeEnum>::CATALOG.module, "task_send");
    }

    #[test]
    fn absence_reasons_match_their_text() {
        assert_wire_values::<TaskAbsenceReason>(|reason| reason.as_str().to_owned());
    }

    #[test]
    fn rerun_codes_match_their_serde_form() {
        assert_wire_values::<RerunErrorCode>(|code| {
            serde_plain::to_string(code).expect("a unit variant serializes")
        });
        // clients/typescript/horsies/src/rerun/errors.ts. The Python client
        // raises exception classes for these cases, with no code.
        let values: Vec<&str> = <RerunErrorCode as CodeEnum>::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(
            values,
            [
                "CONNECT_FAILED",
                "STATEMENT_FAILED",
                "FAMILY_CHECK_FAILED",
                "INVALID_COMMAND",
                "INVALID_POLICY",
                "CLASS_NOT_REGISTERED",
                "IDEMPOTENCY_KEY_REFUSED",
                "VALIDATION_FAILED",
                "CLIENT_FAMILY_MISMATCH",
                "UNKNOWN_STORED_FAMILY",
                "CONTRACT_VIOLATION",
                "DRIVER_FAILED",
                "NO_OPEN_TRANSACTION",
                "RESULT_NOT_TEXT",
                "RETRY_CODE_NOT_DECLARED",
                "TASK_NOT_REGISTERED",
            ]
        );
    }

    #[test]
    fn send_in_catalogs_match_their_text() {
        assert_wire_values::<TransactionNotUsableReason>(|reason| reason.as_str().to_owned());
        let after: Vec<&str> = <CallerTransactionAfter as CodeEnum>::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(
            after,
            [
                "UNCHANGED",
                "USABLE_NOTHING_WRITTEN",
                "USABLE_ANSWER_WRITTEN",
                "ABORTED",
                "MAY_HAVE_WRITTEN",
            ]
        );
        let retry: Vec<&str> = <SendInRetry as CodeEnum>::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(
            retry,
            [
                "NEVER",
                "USE_ASYNC_FORM",
                "WHEN_CAUSE_CLEARS",
                "AFTER_LINE_SETTLES",
                "IN_NEW_TRANSACTION",
                "WHOLE_TRANSACTION",
                "DRIVER_RULE",
            ]
        );
        let send_codes: Vec<&str> = <TaskSendInErrorCode as CodeEnum>::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(
            send_codes,
            [
                "SEND_SUPPRESSED",
                "ASYNC_CONTEXT",
                "VALIDATION_FAILED",
                "PAYLOAD_TOO_LARGE",
                "APP_DATABASE_NOT_DECLARED",
                "TRANSACTION_NOT_USABLE",
                "HANDLE_CONNECT_FAILED",
                "RELEASE_LINE_NEWER",
                "RELEASE_LINE_SUPERSEDED",
                "RELEASE_LINE_NOT_YET_ADVANCED",
                "RELEASE_LINE_MIGRATION_FAILED",
                "TRANSACTION_ON_OTHER_DATABASE",
                "REFUSED",
                "HORSIES_SCHEMA_MISSING",
                "RELEASE_LINE_NOT_READ",
                "STATEMENT_FAILED",
                "ROW_REFUSED",
            ]
        );
        // The four failures that a plain send shares have its code text.
        for shared in [
            TaskSendErrorCode::SendSuppressed,
            TaskSendErrorCode::AsyncContext,
            TaskSendErrorCode::ValidationFailed,
            TaskSendErrorCode::PayloadTooLarge,
        ] {
            assert!(send_codes.contains(&shared.wire_value()), "{shared}");
        }
        let read_codes: Vec<&str> = <CommandReadErrorCode as CodeEnum>::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(
            read_codes,
            [
                "ASYNC_CONTEXT",
                "HANDLE_CONNECT_FAILED",
                "READ_FAILED",
                "ANSWER_UNREADABLE",
            ]
        );
        let rerun_codes: Vec<&str> = <RerunInErrorCode as CodeEnum>::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(
            rerun_codes,
            [
                "ASYNC_CONTEXT",
                "VALIDATION_FAILED",
                "APP_DATABASE_NOT_DECLARED",
                "TRANSACTION_NOT_USABLE",
                "HANDLE_CONNECT_FAILED",
                "RELEASE_LINE_NEWER",
                "RELEASE_LINE_SUPERSEDED",
                "RELEASE_LINE_NOT_YET_ADVANCED",
                "RELEASE_LINE_MIGRATION_FAILED",
                "TRANSACTION_ON_OTHER_DATABASE",
                "REFUSED",
                "CLIENT_FAMILY_MISMATCH",
                "UNKNOWN_STORED_FAMILY",
                "IDEMPOTENCY_KEY_REFUSED",
                "RETRY_CODE_NOT_DECLARED",
                "TASK_NOT_REGISTERED",
                "HORSIES_SCHEMA_MISSING",
                "RELEASE_LINE_NOT_READ",
                "STATEMENT_FAILED",
                "ROW_REFUSED",
            ]
        );
        // The failures that a send in the caller's transaction shares have
        // its code text.
        for shared in &rerun_codes {
            match send_codes.contains(shared) {
                true => {}
                false => assert!(
                    [
                        "CLIENT_FAMILY_MISMATCH",
                        "UNKNOWN_STORED_FAMILY",
                        "IDEMPOTENCY_KEY_REFUSED",
                        "RETRY_CODE_NOT_DECLARED",
                        "TASK_NOT_REGISTERED",
                    ]
                    .contains(shared),
                    "{shared}"
                ),
            }
        }
        for catalog in [
            <TransactionNotUsableReason as CodeEnum>::CATALOG,
            <CallerTransactionAfter as CodeEnum>::CATALOG,
            <SendInRetry as CodeEnum>::CATALOG,
            <TaskSendInErrorCode as CodeEnum>::CATALOG,
            <CommandReadErrorCode as CodeEnum>::CATALOG,
            <RerunInErrorCode as CodeEnum>::CATALOG,
            <InputDisposition as CodeEnum>::CATALOG,
            <ClientFamily as CodeEnum>::CATALOG,
        ] {
            assert_eq!(catalog.module, "send_in", "{}", catalog.type_name);
        }
        assert_wire_values::<InputDisposition>(|disposition| disposition.as_str().to_owned());
        assert_wire_values::<ClientFamily>(|family| family.as_str().to_owned());
    }

    /// The core catalog holds exactly `python`, the members of the Python
    /// catalog of the same name, in Python's order.
    fn assert_python_members<E: CodeEnum>(python: &[&str]) {
        let core: Vec<&str> = E::CATALOG
            .members
            .iter()
            .map(|member| member.value)
            .collect();
        assert_eq!(core, python, "{}", E::CATALOG.type_name);
    }

    #[test]
    fn broker_send_start_and_monitoring_catalogs_equal_python_s() {
        // clients/python/horsies/core/brokers/result_types.py
        assert_python_members::<DatabaseErrorCode>(&[
            "SCHEMA_INIT_FAILED",
            "ENQUEUE_FAILED",
            "PAYLOAD_MISMATCH",
            "IDEMPOTENCY_KEY_CONFLICT",
            "TASK_INFO_QUERY_FAILED",
            "MONITORING_QUERY_FAILED",
            "DATABASE_PING_FAILED",
            "WORKER_PING_FAILED",
            "CLEANUP_FAILED",
            "CLOSE_FAILED",
            "LISTENER_START_FAILED",
            "LISTENER_SUBSCRIBE_FAILED",
            "NO_DATABASE",
            "NO_TYPE_AVAILABLE",
            "INVALID_JSON_PAYLOAD",
            "INVALID_TASK_OPTIONS",
            "ASYNC_CONTEXT",
            "INVALID_INPUT",
            "LISTENER_DISABLED",
            "WAIT_INSIDE_TASK",
            "RELEASE_LINE_NOT_YET_ADVANCED",
            "RELEASE_LINE_NEWER",
            "RELEASE_LINE_SUPERSEDED",
            "RELEASE_LINE_MIGRATION_FAILED",
        ]);
        // clients/python/horsies/core/models/task_send_types.py
        assert_python_members::<TaskSendErrorCode>(&[
            "SEND_SUPPRESSED",
            "ASYNC_CONTEXT",
            "VALIDATION_FAILED",
            "ENQUEUE_FAILED",
            "PAYLOAD_MISMATCH",
            "IDEMPOTENCY_KEY_CONFLICT",
            "PAYLOAD_TOO_LARGE",
            "RELEASE_LINE_NEWER",
            "RELEASE_LINE_SUPERSEDED",
            "RELEASE_LINE_NOT_YET_ADVANCED",
            "RELEASE_LINE_MIGRATION_FAILED",
        ]);
        // clients/python/horsies/core/workflows/start_types.py
        assert_python_members::<WorkflowStartErrorCode>(&[
            "DATABASE_NOT_CONFIGURED",
            "VALIDATION_FAILED",
            "WORKFLOW_ID_CONFLICT",
            "WORKFLOW_COMMAND_CONFLICT",
            "ENQUEUE_FAILED",
            "ASYNC_CONTEXT",
            "RELEASE_LINE_NEWER",
            "RELEASE_LINE_SUPERSEDED",
            "RELEASE_LINE_NOT_YET_ADVANCED",
            "RELEASE_LINE_MIGRATION_FAILED",
        ]);
        // clients/python/horsies/monitoring/errors.py
        assert_python_members::<MonitoringQueryErrorCode>(&[
            "DATABASE_OPERATION_FAILED",
            "HISTORY_CONTRACT_VIOLATION",
        ]);
        // clients/python/horsies/monitoring/task_actions.py
        assert_python_members::<TaskActionErrorCode>(&[
            "TASK_NOT_FOUND",
            "TASK_NOT_CANCELLABLE",
            "TASK_IS_WORKFLOW_TASK",
            "DATABASE_OPERATION_FAILED",
            "OUTCOME_UNKNOWN",
            "STORED_DATA_INVALID",
        ]);
    }

    #[test]
    fn built_in_task_code_catalogs_equal_python_s() {
        // clients/python/horsies/core/models/tasks.py; WORKFLOW_START_INCOMPLETE and
        // START_REFUSED are the approved additions, last in the catalog.
        assert_python_members::<OperationalCode>(&[
            "UNHANDLED_EXCEPTION",
            "TASK_EXCEPTION",
            "WORKER_CRASHED",
            "DATABASE_ERROR",
            "WORKER_RESOLUTION_ERROR",
            "WORKER_SERIALIZATION_ERROR",
            "RESULT_DESERIALIZATION_ERROR",
            "WORKFLOW_ENQUEUE_FAILED",
            "SUBWORKFLOW_LOAD_FAILED",
            "WORKFLOW_RECOVERY_LIMIT_REACHED",
            "SUBWORKFLOW_DEPTH_LIMIT_REACHED",
            "TASK_BLOCKED_LOOP",
            "NEIGHBOUR_BLOCKED_LOOP",
            "WORKFLOW_START_INCOMPLETE",
            "START_REFUSED",
        ]);
        assert_python_members::<ContractCode>(&[
            "RETURN_TYPE_MISMATCH",
            "WORKFLOW_CONTEXT_MISSING_ID",
            "NODE_NOT_IN_CONTEXT",
            "NO_TYPE_AVAILABLE",
        ]);
        assert_python_members::<RetrievalCode>(&[
            "WAIT_TIMEOUT",
            "TASK_NOT_FOUND",
            "WORKFLOW_NOT_FOUND",
            "NODE_NOT_FOUND",
            "RESULT_NOT_AVAILABLE",
            "RESULT_NOT_READY",
            "ASYNC_CONTEXT",
            "INVALID_INPUT",
            "WAIT_INSIDE_TASK",
            "UNKNOWN_CUSTOM_CODE",
        ]);
        assert_python_members::<OutcomeCode>(&[
            "TASK_CANCELLED",
            "TASK_EXPIRED",
            "TASK_TIMEOUT",
            "WORKFLOW_PAUSED",
            "WORKFLOW_EXPIRED",
            "WORKFLOW_FAILED",
            "WORKFLOW_CANCELLED",
            "UPSTREAM_SKIPPED",
            "SUB_WORKFLOW_FAILED",
            "WORKFLOW_SUCCESS_CASE_NOT_MET",
            "WORKFLOW_OUTPUT_SKIPPED",
        ]);
    }

    #[test]
    fn the_all_lists_of_the_task_code_families_follow_the_catalog() {
        let catalog = |catalog: CodeCatalog| -> Vec<String> {
            catalog
                .members
                .iter()
                .map(|member| member.value.to_owned())
                .collect()
        };
        assert_eq!(
            OperationalCode::ALL.map(|code| code.to_string()).to_vec(),
            catalog(<OperationalCode as CodeEnum>::CATALOG)
        );
        assert_eq!(
            ContractCode::ALL.map(|code| code.to_string()).to_vec(),
            catalog(<ContractCode as CodeEnum>::CATALOG)
        );
        assert_eq!(
            RetrievalCode::ALL.map(|code| code.to_string()).to_vec(),
            catalog(<RetrievalCode as CodeEnum>::CATALOG)
        );
        assert_eq!(
            OutcomeCode::ALL.map(|code| code.to_string()).to_vec(),
            catalog(<OutcomeCode as CodeEnum>::CATALOG)
        );
    }

    #[test]
    fn status_and_absence_catalogs_equal_python_s() {
        // clients/python/horsies/core/types/status.py
        assert_python_members::<TaskStatus>(&[
            "PENDING",
            "CLAIMED",
            "RUNNING",
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "EXPIRED",
        ]);
        assert_python_members::<TaskAttemptOutcome>(&[
            "COMPLETED",
            "FAILED",
            "WORKER_FAILURE",
            "CANCELLED",
        ]);
        // clients/python/horsies/core/models/workflow/enums.py
        assert_python_members::<WorkflowStatus>(&[
            "PENDING",
            "RUNNING",
            "COMPLETED",
            "FAILED",
            "PAUSED",
            "CANCELLED",
            "EXPIRED",
        ]);
        assert_python_members::<WorkflowNodeStatus>(&[
            "PENDING",
            "READY",
            "ENQUEUED",
            "RUNNING",
            "COMPLETED",
            "FAILED",
            "SKIPPED",
        ]);
        // clients/python/horsies/_catalog/history.py
        assert_python_members::<TaskAbsenceReason>(&[
            "PREDATES_RETAINED_HISTORY",
            "WITHIN_RETAINED_HISTORY",
            "NOT_CLASSIFIED",
        ]);
    }

    #[test]
    fn the_handle_catalog_is_python_s() {
        // clients/python/horsies/core/models/workflow/handle_types.py
        assert_python_members::<WorkflowHandleErrorCode>(&[
            "WORKFLOW_NOT_FOUND",
            "DATABASE_OPERATION_FAILED",
            "STORED_DATA_INVALID",
            "RESUME_RECOVERY_FAILED",
            "ASYNC_CONTEXT",
            "INVALID_WORKFLOW_ID",
        ]);
    }

    /// The constant and the terminal members of a lifecycle catalog.
    fn lifecycle(catalog: CodeCatalog) -> (&'static str, &'static [&'static str]) {
        match catalog.terminal_states {
            TerminalStates::Lifecycle { constant, members } => (constant, members),
            TerminalStates::NotALifecycle => {
                panic!("{} records no terminal members", catalog.type_name)
            }
        }
    }

    /// The terminal members that the derive recorded are the names of the
    /// variants for which `is_terminal` holds, in declaration order.
    fn assert_terminal_members_follow<E: CodeEnum>(is_terminal: impl Fn(&E) -> bool) {
        let rule: Vec<&str> = E::VARIANTS
            .iter()
            .zip(E::CATALOG.members)
            .filter(|(variant, _member)| is_terminal(variant))
            .map(|(_variant, member)| member.name)
            .collect();
        let (_constant, members) = lifecycle(E::CATALOG);
        assert_eq!(members, rule.as_slice(), "{}", E::CATALOG.type_name);
    }

    #[test]
    fn status_terminal_members_follow_the_core_rule() {
        assert_terminal_members_follow::<TaskStatus>(|status| status.is_terminal());
        assert_terminal_members_follow::<WorkflowStatus>(|status| status.is_terminal());
        assert_terminal_members_follow::<WorkflowNodeStatus>(|status| status.is_terminal());
    }

    #[test]
    fn status_terminal_members_equal_python_s() {
        // clients/python/horsies/core/types/status.py
        let (constant, members) = lifecycle(<TaskStatus as CodeEnum>::CATALOG);
        assert_eq!(constant, "TASK_TERMINAL_STATES");
        assert_eq!(members, ["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"]);
        // clients/python/horsies/core/models/workflow/enums.py
        let (constant, members) = lifecycle(<WorkflowStatus as CodeEnum>::CATALOG);
        assert_eq!(constant, "WORKFLOW_TERMINAL_STATES");
        assert_eq!(members, ["COMPLETED", "FAILED", "CANCELLED", "EXPIRED"]);
        let (constant, members) = lifecycle(<WorkflowNodeStatus as CodeEnum>::CATALOG);
        assert_eq!(constant, "WORKFLOW_NODE_TERMINAL_STATES");
        assert_eq!(members, ["COMPLETED", "FAILED", "SKIPPED"]);
    }

    #[test]
    fn only_the_three_status_catalogs_are_lifecycles() {
        let lifecycles: Vec<&str> = CODE_CATALOGS
            .iter()
            .filter(|catalog| match catalog.terminal_states {
                TerminalStates::Lifecycle { .. } => true,
                TerminalStates::NotALifecycle => false,
            })
            .map(|catalog| catalog.type_name)
            .collect();
        assert_eq!(
            lifecycles,
            ["TaskStatus", "WorkflowStatus", "WorkflowNodeStatus"]
        );
    }

    #[test]
    fn class_names_are_unique_and_names_and_values_are_unique_per_class() {
        let mut classes = HashSet::new();
        for catalog in CODE_CATALOGS {
            assert!(classes.insert(catalog.type_name), "{}", catalog.type_name);
            let mut names = HashSet::new();
            let mut values = HashSet::new();
            for member in catalog.members {
                assert!(
                    names.insert(member.name),
                    "{}.{}",
                    catalog.type_name,
                    member.name
                );
                assert!(
                    values.insert(member.value),
                    "{}.{} = {}",
                    catalog.type_name,
                    member.name,
                    member.value
                );
            }
        }
    }

    #[test]
    fn module_and_member_names_are_python_identifiers() {
        let identifier = |text: &str| {
            text.chars()
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
                && text
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
        };
        for catalog in CODE_CATALOGS {
            assert!(identifier(catalog.module), "{}", catalog.module);
            assert!(identifier(catalog.type_name), "{}", catalog.type_name);
            for member in catalog.members {
                assert!(identifier(member.name), "{}", member.name);
            }
            match catalog.terminal_states {
                TerminalStates::Lifecycle { constant, .. } => {
                    assert!(identifier(constant), "{constant}");
                }
                TerminalStates::NotALifecycle => {}
            }
        }
    }

    #[test]
    fn a_member_is_blocking_form_only_if_and_only_if_it_is_async_context() {
        let mut marked: Vec<&str> = Vec::new();
        for catalog in CODE_CATALOGS {
            for member in catalog.members {
                let async_context = member.name == "ASYNC_CONTEXT";
                match member.forms {
                    CallForms::BlockingFormOnly => {
                        assert!(async_context, "{}.{}", catalog.type_name, member.name);
                        marked.push(catalog.type_name);
                    }
                    CallForms::AnyForm => {
                        assert!(!async_context, "{}.{}", catalog.type_name, member.name);
                    }
                }
            }
        }
        assert_eq!(
            marked,
            [
                "DatabaseErrorCode",
                "TaskSendErrorCode",
                "WorkflowStartErrorCode",
                "WorkflowHandleErrorCode",
                "RetrievalCode",
                "TaskSendInErrorCode",
                "CommandReadErrorCode",
                "RerunInErrorCode",
            ],
        );
    }

    /// The call forms of the members that the `code` slot of `class` holds:
    /// its one member, or each member of its code subset.
    fn code_slot_forms(catalog: &ErrorCatalog, class: &ErrorClass) -> Vec<CallForms> {
        let codes = catalog.code_catalog;
        match class.slots.first() {
            Some(ErrorSlot::CodeMember { member }) => vec![
                codes
                    .member_named(member)
                    .unwrap_or_else(|| panic!("{}: {member} is not a member", class.type_name))
                    .forms,
            ],
            Some(ErrorSlot::CodeSubset { subset }) => code_subsets()
                .into_iter()
                .find(|known| known.name == *subset)
                .unwrap_or_else(|| panic!("{}: {subset} is not a code subset", class.type_name))
                .members
                .into_iter()
                .map(|value| {
                    codes
                        .members
                        .iter()
                        .find(|member| member.value == value)
                        .unwrap_or_else(|| panic!("{}: {value} is not a member", class.type_name))
                        .forms
                })
                .collect(),
            other => panic!("{} starts with {other:?}, not its code", class.type_name),
        }
    }

    #[test]
    fn the_four_async_context_classes_read_blocking_form_only_through_their_code_member() {
        let mut marked: Vec<&str> = Vec::new();
        for catalog in ERROR_CATALOGS {
            for class in catalog.classes {
                let forms = code_slot_forms(catalog, class);
                if forms.contains(&CallForms::BlockingFormOnly) {
                    assert_eq!(forms, [CallForms::BlockingFormOnly], "{}", class.type_name);
                    marked.push(class.type_name);
                }
            }
        }
        assert_eq!(
            marked,
            [
                "DatabaseAsyncContext",
                "WorkflowHandleAsyncContext",
                "TaskSendAsyncContext",
                "WorkflowStartAsyncContext",
            ],
        );
    }
}
