//! The error classes of the core's catalogs, as static data for clients.
//!
//! An error enum of the core has one variant per error class that the core
//! produces. `#[derive(horsies_core_derive::ErrorCatalog)]` records, per
//! variant, the class: its name, its doc (the variant's `///` lines),
//! and its slots in order. `horsies-codegen` renders the classes
//! and the union of each catalog from [`ERROR_CATALOGS`], so a class is
//! named once, here. The classes that only one client produces stay in
//! that client; each public union of a client is a generated union plus them.
//!
//! The slots of a class, in order:
//!
//! 1. `code`: a fixed member of the code catalog, or an instance field
//!    typed by a subset of it ([`CodeSubset`]);
//! 2. `retryable`, false for a class whose call a repeat does not
//!    complete, or true for a class whose same call, unchanged, can succeed
//!    later;
//! 3. the fields of the variant, in declaration order, each with its
//!    type and whether the text form of the class shows it;
//! 4. `cause`, the core's failure of the cause, for a class that has one.
//!
//! Adding an error enum: derive `ErrorCatalog` on it, add it to
//! [`ERROR_CATALOGS`], and name its per-operation unions in
//! [`ERROR_UNIONS`].
//!
//! A field type of a class that is a record of its own (the payload of a
//! send) is a [`RecordClass`] in [`ERROR_RECORDS`], and a text type that a
//! record field holds is a [`TextNewType`] in [`TEXT_NEW_TYPES`]. They are
//! written by hand here: the core's own structs hold the same facts in Rust
//! types.
//!
//! A client builds the class of a value from [`ErrorClassValues`]
//! (`#[derive(horsies_core_derive::ErrorClassValues)]`): the values of the
//! instance slots, by name, in the class's order. The `cause` slot is
//! built from the variant's typed cause (`#[error_slot(cause)]`, an
//! [`ExceptionCause`]), so the class keeps the cause's own text. A
//! refusal whose cause is a class that the client defines (a rule of a
//! value, a JSON text that does not read) names that class
//! ([`ClientExceptionClass`]).
//!
//! [`EXCEPTION_CLASSES`] are the exception classes that the core defines
//! for its clients (for example `OutcomeDecodeError`): failures whose one
//! argument is their message.

use uuid::Uuid;

use crate::broker::{BrokerCheckCause, BrokerError, BrokerOperationSource, BrokerRefusalCause};
use crate::catalog::{CodeCatalog, CodeEnum};
use crate::core::history::ddl::classes::DEFAULT_RETENTION_CLASS_KEY;
use crate::core::lifecycle::OutcomeDecodeError;
use crate::core::task::send_types::{TaskSendError, TaskSendPayload};
use crate::failure_cause::FailureCause;
use crate::{DatabaseOperationError, DatabaseOperationFailedCode};

/// Map a boolean retryable flag from an error catalog slot to the closed
/// [`crate::catalog::RetryCondition`] (`Later` vs `AfterCallChange`).
pub const fn retry_condition_of_retryable(retryable: bool) -> crate::catalog::RetryCondition {
    match retryable {
        true => crate::catalog::RetryCondition::Later,
        false => crate::catalog::RetryCondition::AfterCallChange,
    }
}

/// The type of an instance field of a generated class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotType {
    /// Text.
    Str,
    /// A truth value.
    Bool,
    /// A whole number.
    Int,
    /// A UUID.
    Uuid,
    /// The text of a UUID: a workflow id of the Python client.
    UuidText,
    /// A task status, the code catalog of the `status` module.
    TaskStatus,
    /// The send payload, the record [`TASK_SEND_PAYLOAD`] in the module of
    /// the class.
    TaskSendPayload,
}

/// Whether the generated `repr` of a class shows a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotRepr {
    Shown,
    /// A message or a cause, which the text form of the class leaves out
    /// because it can be long or hold data of the caller.
    Hidden,
}

/// Whether the `cause` slot always has a cause. The cause is the value that
/// [`ExceptionValue`] names: the core's failure class of the cause, a
/// generated exception class, or a class that the client defines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExceptionType {
    /// The slot always holds a cause.
    Exception,
    /// The slot holds a cause, or [`ExceptionValue::NoCause`] when a check
    /// of the core found the failure.
    ExceptionOrNoCause,
}

/// One slot of a generated class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorSlot {
    /// `code` is a fixed member of the code catalog.
    CodeMember { member: &'static str },
    /// `code` is an instance field typed by a subset of the code catalog,
    /// named by [`CodeSubset::name`].
    CodeSubset { subset: &'static str },
    /// `retryable` is false: a repeat of the same call does not complete
    /// it. The caller must change the call.
    NeverRetryable,
    /// `retryable` is true: a repeat of the same call, unchanged, can
    /// succeed later. It does not say that a repeat is safe.
    AlwaysRetryable,
    /// An instance field of the variant.
    Field {
        name: &'static str,
        slot_type: SlotType,
        repr: SlotRepr,
    },
    /// `cause`, built from the cause of the variant (`failure_cause()`).
    /// The text form of the class leaves it out.
    Exception { cause_type: ExceptionType },
}

/// The class of one variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorClass {
    /// The name of the class.
    pub type_name: &'static str,
    /// The class doc, from the variant's `///` lines.
    pub doc: &'static str,
    /// The slots in their order.
    pub slots: &'static [ErrorSlot],
}

/// The classes of one error enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorCatalog {
    /// The module that holds the classes.
    pub module: &'static str,
    /// The code catalog of the `code` slots.
    pub code_catalog: CodeCatalog,
    /// The name of the union of every class of the enum.
    pub union: &'static str,
    pub union_doc: &'static str,
    /// The classes in variant order.
    pub classes: &'static [ErrorClass],
}

/// An error enum whose classes the derive recorded.
pub trait ErrorEnum: 'static {
    /// The code catalog of the enum's `code`.
    type Code: CodeEnum;
    /// The classes of the enum.
    const ERROR_CATALOG: ErrorCatalog;
    /// The catalog code of this value.
    fn error_code(&self) -> Self::Code;
    /// The class name of this value's variant.
    fn type_name(&self) -> &'static str;
}

/// An error enum whose instance slot values the derive generates
/// (`#[derive(horsies_core_derive::ErrorClassValues)]`). Each variant with
/// a `cause` slot carries its typed cause.
pub trait ErrorClassValues: ErrorEnum {
    /// The values of the instance slots of this value's class
    /// ([`ErrorEnum::type_name`]), by name, in the class's slot order:
    /// the `code` field of a subset, the fields, then
    /// `cause`. The class values (`code` of one member, the fixed
    /// `retryable` of a class) are not instance slots. Pure.
    fn slot_values(&self) -> Vec<SlotValue<'_>>;
}

/// The value of one instance slot of a generated class, with its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotValue<'a> {
    pub name: &'static str,
    pub value: SlotData<'a>,
}

/// The value of an instance slot, by the type of the slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotData<'a> {
    /// Text.
    Str(&'a str),
    /// Text that the core writes from a typed field (its `Display`): the
    /// slot type is [`SlotType::Str`], as for [`SlotData::Str`].
    Text(String),
    /// A truth value.
    Bool(bool),
    /// A whole number: any integer field of 64 bits or less, widened.
    Int(i128),
    /// The send payload, the record [`TASK_SEND_PAYLOAD`]: a client builds
    /// it from [`TaskSendPayload::record_values`].
    TaskSendPayload(&'a TaskSendPayload),
    /// A UUID.
    Uuid(Uuid),
    /// The text of the UUID.
    UuidText(Uuid),
    /// A member of a code catalog: the type of `catalog`, with the wire
    /// value `value`.
    CodeMember {
        catalog: CodeCatalog,
        value: &'static str,
    },
    /// The `cause` slot.
    Exception(ExceptionValue),
}

impl<'a> SlotData<'a> {
    /// The member of `code` in its catalog. Pure.
    pub fn member<C: CodeEnum>(code: &C) -> Self {
        Self::CodeMember {
            catalog: C::CATALOG,
            value: code.wire_value(),
        }
    }
}

/// The exception that a client builds from a typed cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExceptionValue {
    /// The core's failure class of `cause`, with the operation that failed
    /// as its subject. `text` is the cause's own text; for a server error the
    /// class carries the server's primary message instead.
    CoreFailure {
        text: String,
        retryable: bool,
        cause: FailureCause,
    },
    /// An instance of a generated exception class with `text` as its one
    /// argument.
    Generated { class: ExceptionClass, text: String },
    /// An instance of an exception class that the client defines, not the
    /// core, with `text` as its one argument: the exception of a refusal
    /// that the client's reference raised itself.
    ClientClass {
        class: ClientExceptionClass,
        text: String,
    },
    /// No exception: a check of the core found the failure. Only a slot
    /// with an optional cause ([`ExceptionType::ExceptionOrNoCause`]) holds
    /// it.
    NoCause,
}

/// An exception class that the client defines, which the cause of a
/// refusal names. The core holds no definition of it: the client maps each
/// member to its own class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientExceptionClass {
    /// A rule refused a value; the text is the rule.
    ValueError,
    /// A text does not read as JSON; the text is the reader's error.
    SerializationError,
}

/// The typed cause of a variant with a `cause` slot: the value that
/// the client builds the exception from.
pub trait ExceptionCause {
    /// The exception of this cause. Pure.
    fn exception_value(&self) -> ExceptionValue;
}

/// A boxed cause is the exception of the cause in the box: a variant keeps
/// a large cause in a `Box` so that its error stays small.
impl<T: ExceptionCause + ?Sized> ExceptionCause for Box<T> {
    fn exception_value(&self) -> ExceptionValue {
        T::exception_value(self)
    }
}

/// A broker error is the core's class of its cause, with its text and its
/// retry rule.
impl ExceptionCause for BrokerError {
    fn exception_value(&self) -> ExceptionValue {
        ExceptionValue::CoreFailure {
            text: self.to_string(),
            retryable: self.is_retryable(),
            cause: self.failure_cause(),
        }
    }
}

// Deferred to workflow-engine phase: `ExceptionCause for WorkflowError`.

/// What a broker operation met is the core's class of its cause, with its
/// own text and its retry rule; a broker error inside it is that broker
/// error's exception.
impl ExceptionCause for BrokerOperationSource {
    fn exception_value(&self) -> ExceptionValue {
        match self {
            Self::Broker(error) => error.exception_value(),
            Self::Listen(_) | Self::TaskInfoMoved { .. } | Self::ArgumentUnreadable(_) => {
                ExceptionValue::CoreFailure {
                    text: self.to_string(),
                    retryable: self.is_retryable(),
                    cause: self.failure_cause(),
                }
            }
        }
    }
}

// Deferred to observability phase: `ExceptionCause for MonitoringQueryErrorSource`.

/// The error that refused a value is its broker error's exception; a check
/// of the core is `NoCause()`.
impl ExceptionCause for BrokerCheckCause {
    fn exception_value(&self) -> ExceptionValue {
        match self {
            Self::Error(error) => error.exception_value(),
            Self::Check => ExceptionValue::NoCause,
        }
    }
}

/// A check of the core is `NoCause()`; a text that does not read as JSON
/// is the client's JSON error with the reader's text; a rule is the
/// client's value error with the rule's text.
impl ExceptionCause for BrokerRefusalCause {
    fn exception_value(&self) -> ExceptionValue {
        match self {
            Self::Check => ExceptionValue::NoCause,
            Self::JsonUnreadable(reader_error) => ExceptionValue::ClientClass {
                class: ClientExceptionClass::SerializationError,
                text: reader_error.clone(),
            },
            Self::ValueRule(rule) => ExceptionValue::ClientClass {
                class: ClientExceptionClass::ValueError,
                text: rule.clone(),
            },
        }
    }
}

// Deferred to workflow-engine and observability phases:
// `ExceptionCause for StartRefusalCause`, `ExceptionCause for HistoryContractSource`.

/// A row outside the wire contract is an `OutcomeDecodeError` with the
/// error's text.
impl ExceptionCause for OutcomeDecodeError {
    fn exception_value(&self) -> ExceptionValue {
        ExceptionValue::Generated {
            class: OUTCOME_DECODE_ERROR,
            text: self.to_string(),
        }
    }
}

/// An exception class of the core for its clients: an `Exception` subclass
/// whose one argument is its message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExceptionClass {
    /// The module that holds the class.
    pub module: &'static str,
    /// The name of the class.
    pub type_name: &'static str,
    /// The class doc.
    pub doc: &'static str,
}

/// A row that the database returned does not satisfy the wire contract
/// (Python `horsies.core.lifecycle.outcomes.OutcomeDecodeError`;
/// [`OutcomeDecodeError`] in the core).
pub const OUTCOME_DECODE_ERROR: ExceptionClass = ExceptionClass {
    module: "lifecycle_errors",
    type_name: "OutcomeDecodeError",
    doc: "The returned row does not satisfy the wire contract.\n\n\
          Never raised for a task outcome — only when the database returned\n\
          something this code cannot interpret, which means one side is running\n\
          against a contract the other does not implement.",
};

/// The database state violates an invariant of the history reads (Python
/// `horsies.core.history.errors.HistoryContractError`; the core's
/// [`HistoryContractSource`]).
pub const HISTORY_CONTRACT_ERROR: ExceptionClass = ExceptionClass {
    module: "history_errors",
    type_name: "HistoryContractError",
    doc: "The database state violates an invariant this subsystem relies on.",
};

/// Every exception class of the core for the clients, in render order.
pub const EXCEPTION_CLASSES: &[ExceptionClass] = &[OUTCOME_DECODE_ERROR, HISTORY_CONTRACT_ERROR];

/// A union of some classes of one catalog: the failures of one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorUnion {
    /// The module of the catalog of its classes.
    pub module: &'static str,
    pub name: &'static str,
    pub doc: &'static str,
    /// The class names, each a class of the catalog.
    pub members: &'static [&'static str],
}

/// A subset of a code catalog: the type of a `code` field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeSubset {
    /// The module of the catalog that uses it.
    pub module: &'static str,
    pub name: &'static str,
    pub doc: &'static str,
    /// The code catalog of the members.
    pub code_catalog: CodeCatalog,
    /// The wire values of the members, in their order.
    pub members: Vec<&'static str>,
}

/// Every error catalog that the clients get, in render order.
pub const ERROR_CATALOGS: &[ErrorCatalog] = &[
    <DatabaseOperationError as ErrorEnum>::ERROR_CATALOG,
    // Deferred to workflow-engine and observability phases:
    // WorkflowHandleError, MonitoringQueryError, TaskActionError, WorkflowStartError
    <TaskSendError as ErrorEnum>::ERROR_CATALOG,
];

/// The type of a field of a generated record class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordFieldType {
    /// Text.
    Str,
    /// A whole number.
    Int,
    /// A point in time.
    DateTime,
    /// Text, or no value.
    OptionalStr,
    /// A whole number, or no value.
    OptionalInt,
    /// A point in time, or no value.
    OptionalDateTime,
    /// A [`RETENTION_CLASS_KEY`], or no value.
    OptionalRetentionClassKey,
}

/// The default of a field of a generated record class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldDefault {
    /// No default: the caller gives the value.
    Required,
    /// No value.
    NoneValue,
    /// [`DEFAULT_RETENTION_CLASS`], a constant of [`RETENTION_CLASS_KEY`].
    DefaultRetentionClassKey,
}

/// One field of a generated record class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordField {
    pub name: &'static str,
    pub field_type: RecordFieldType,
    pub default: FieldDefault,
    /// Comment lines above the field; empty for none.
    pub note: &'static str,
}

/// A record that a field of an error class holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordClass {
    /// The module that holds the record.
    pub module: &'static str,
    pub type_name: &'static str,
    pub doc: &'static str,
    /// The fields in their order: each field with a default comes
    /// after every field without one.
    pub fields: &'static [RecordField],
}

/// A named value of a [`TextNewType`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewTypeConstant {
    pub name: &'static str,
    pub doc: &'static str,
    pub value: &'static str,
}

/// A named text type, with its named values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextNewType {
    /// The module that holds it.
    pub module: &'static str,
    pub name: &'static str,
    pub doc: &'static str,
    pub constants: &'static [NewTypeConstant],
}

/// The key of a retention class, and the key of the default class.
pub const RETENTION_CLASS_KEY: TextNewType = TextNewType {
    module: "retention_class",
    name: "RetentionClassKey",
    doc: "The key of a finite period class.\n\
          \n\
          The enqueue paths take this type, so a raw string key is a type error at\n\
          a typed call site, not a row that has no partition later. Like\n\
          ``RetentionDays``, it is static only: ``RetentionClassKey('x')`` runs.",
    constants: &[DEFAULT_RETENTION_CLASS],
};

/// The key of the class that an enqueue stamps when the caller names none.
pub const DEFAULT_RETENTION_CLASS: NewTypeConstant = NewTypeConstant {
    name: "DEFAULT_RETENTION_CLASS_KEY",
    doc: "The class every enqueue stamps unless the caller says otherwise:\n\
          ``standard_30d``, an immutable 30-day finite class.\n\
          \n\
          Forever is chosen only by an explicit ``None``: a forever default would\n\
          exempt every unconfigured task from retention.",
    value: DEFAULT_RETENTION_CLASS_KEY,
};

/// Every text type that the clients get, in render order.
pub const TEXT_NEW_TYPES: &[TextNewType] = &[RETENTION_CLASS_KEY];

/// The payload of a send that the resend methods send again (Python
/// `TaskSendPayload`). The core's [`crate::core::task::send_types::TaskSendPayload`]
/// holds the same facts with a resolved retention.
pub const TASK_SEND_PAYLOAD: RecordClass = RecordClass {
    module: <TaskSendError as ErrorEnum>::ERROR_CATALOG.module,
    type_name: "TaskSendPayload",
    doc: "Serialized envelope for an idempotent resend.\n\
          \n\
          All value fields are pre-serialized to avoid round-trip issues.\n\
          The resend methods extract this payload directly — no user args needed.",
    fields: &[
        RecordField {
            name: "task_name",
            field_type: RecordFieldType::Str,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "queue",
            field_type: RecordFieldType::Str,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "priority",
            field_type: RecordFieldType::Int,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "input_json",
            field_type: RecordFieldType::OptionalStr,
            default: FieldDefault::Required,
            note: "The task input as JSON text: the keyword arguments as one object, or\n\
                   None for a send with none (stored as ``{}``).",
        },
        RecordField {
            name: "sent_at",
            field_type: RecordFieldType::DateTime,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "good_until",
            field_type: RecordFieldType::OptionalDateTime,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "enqueue_delay_seconds",
            field_type: RecordFieldType::OptionalInt,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "task_options",
            field_type: RecordFieldType::OptionalStr,
            default: FieldDefault::Required,
            note: "",
        },
        RecordField {
            name: "idempotency_key",
            field_type: RecordFieldType::OptionalStr,
            default: FieldDefault::NoneValue,
            note: "The caller's idempotency key, distinct from task identity. Riding the\n\
                   payload keeps the uncertain-commit resend keyed: a replayed send\n\
                   claims with the same key it first sent.",
        },
        RecordField {
            name: "idempotency_key_horizon_micros",
            field_type: RecordFieldType::OptionalInt,
            default: FieldDefault::NoneValue,
            note: "The key horizon that the send resolved, in microseconds: the key's,\n\
                   else the task's, else the app's. ``None`` exactly when\n\
                   ``idempotency_key`` is ``None``. A replayed send claims with the same\n\
                   horizon.",
        },
        RecordField {
            name: "retention_class_key",
            field_type: RecordFieldType::OptionalRetentionClassKey,
            default: FieldDefault::DefaultRetentionClassKey,
            note: "The retention class snapshotted at enqueue. ``None`` means forever,\n\
                   so the field defaults to the immutable 30-day class rather than to\n\
                   ``None``: a payload that never had the field set must not read as\n\
                   a forever request on replay.",
        },
    ],
};

/// Every record class that the clients get, in render order.
pub const ERROR_RECORDS: &[RecordClass] = &[TASK_SEND_PAYLOAD];

/// The value of one field of a generated record class, by the field's
/// type ([`RecordFieldType`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordValue<'a> {
    /// Text.
    Str(&'a str),
    /// A whole number.
    Int(i64),
    /// A point in time, in UTC.
    DateTime(chrono::DateTime<chrono::Utc>),
    /// Text, or no value.
    OptionalStr(Option<&'a str>),
    /// A whole number, or no value.
    OptionalInt(Option<i64>),
    /// A point in time in UTC, or no value.
    OptionalDateTime(Option<chrono::DateTime<chrono::Utc>>),
    /// A retention class key: the key text, or `None` for forever.
    OptionalRetentionClassKey(Option<String>),
}

/// The value of one field of a generated record class, with its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordFieldValue<'a> {
    pub name: &'static str,
    pub value: RecordValue<'a>,
}

/// The unions of the failures of one operation that the core produces, in
/// render order. The public union of a client adds its client-only
/// classes.
pub const ERROR_UNIONS: &[ErrorUnion] = &[
    ErrorUnion {
        module: <DatabaseOperationError as ErrorEnum>::ERROR_CATALOG.module,
        name: "DatabaseCoreEnqueueError",
        doc: "Every failure of an enqueue that the core gives.",
        members: &[
            "DatabaseEnqueueFailed",
            "DatabasePayloadMismatch",
            "DatabaseIdempotencyKeyConflict",
            "DatabaseInvalidTaskOptions",
            "DatabaseInvalidInput",
            "DatabaseReleaseLineNewer",
            "DatabaseReleaseLineSuperseded",
            "DatabaseReleaseLineNotYetAdvanced",
            "DatabaseReleaseLineMigrationFailed",
        ],
    },
    ErrorUnion {
        module: <DatabaseOperationError as ErrorEnum>::ERROR_CATALOG.module,
        name: "DatabaseCoreSchemaInstallError",
        doc: "Every failure of a schema install that the core gives.",
        members: &[
            "DatabaseOperationFailed",
            "DatabaseReleaseLineNewer",
            "DatabaseReleaseLineNotYetAdvanced",
            "DatabaseReleaseLineSuperseded",
            "DatabaseReleaseLineMigrationFailed",
        ],
    },
];

/// The subsets that the `code` field of a class holds.
pub fn code_subsets() -> Vec<CodeSubset> {
    vec![CodeSubset {
        module: <DatabaseOperationError as ErrorEnum>::ERROR_CATALOG.module,
        name: "DatabaseOperationFailedCode",
        doc: "The operation codes of ``DatabaseOperationFailed``.",
        code_catalog: <crate::DatabaseErrorCode as CodeEnum>::CATALOG,
        members: DatabaseOperationFailedCode::ALL
            .iter()
            .map(|code| code.broker_code().wire_value())
            .collect(),
    }]
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// Every class name, across the catalogs.
    fn class_names() -> Vec<&'static str> {
        ERROR_CATALOGS
            .iter()
            .flat_map(|catalog| catalog.classes.iter().map(|class| class.type_name))
            .collect()
    }

    #[test]
    fn each_class_is_named_once() {
        let names = class_names();
        let unique: HashSet<&str> = names.iter().copied().collect();
        assert_eq!(unique.len(), names.len(), "{names:?}");
    }

    #[test]
    fn each_class_code_is_a_member_of_its_catalog() {
        for catalog in ERROR_CATALOGS {
            let members: HashSet<&str> = catalog
                .code_catalog
                .members
                .iter()
                .map(|member| member.name)
                .collect();
            for class in catalog.classes {
                match class.slots.first() {
                    Some(ErrorSlot::CodeMember { member }) => {
                        assert!(members.contains(member), "{}: {member}", class.type_name);
                    }
                    Some(ErrorSlot::CodeSubset { subset }) => {
                        assert!(
                            code_subsets().iter().any(|known| known.name == *subset),
                            "{}: {subset}",
                            class.type_name
                        );
                    }
                    other => panic!("{} starts with {other:?}, not its code", class.type_name),
                }
            }
        }
    }

    #[test]
    fn the_cause_is_the_last_slot() {
        for catalog in ERROR_CATALOGS {
            for class in catalog.classes {
                let exceptions: Vec<usize> = class
                    .slots
                    .iter()
                    .enumerate()
                    .filter(|(_, slot)| matches!(slot, ErrorSlot::Exception { .. }))
                    .map(|(position, _)| position)
                    .collect();
                match exceptions.as_slice() {
                    [] => {}
                    [position] => {
                        assert_eq!(*position, class.slots.len() - 1, "{}", class.type_name);
                    }
                    more => panic!("{} has {} exception slots", class.type_name, more.len()),
                }
            }
        }
    }

    #[test]
    fn each_union_member_is_a_class_of_its_catalog() {
        for union in ERROR_UNIONS {
            let catalog = ERROR_CATALOGS
                .iter()
                .find(|catalog| catalog.module == union.module)
                .unwrap_or_else(|| panic!("{}: no catalog in {}", union.name, union.module));
            for member in union.members {
                assert!(
                    catalog
                        .classes
                        .iter()
                        .any(|class| class.type_name == *member),
                    "{}: {member}",
                    union.name
                );
            }
        }
    }

    #[test]
    fn the_operation_codes_are_python_s_subset_in_python_s_order() {
        let [subset] = code_subsets()
            .try_into()
            .unwrap_or_else(|subsets: Vec<CodeSubset>| panic!("one subset, got {}", subsets.len()));
        assert_eq!(
            subset.members,
            [
                "SCHEMA_INIT_FAILED",
                "TASK_INFO_QUERY_FAILED",
                "MONITORING_QUERY_FAILED",
                "DATABASE_PING_FAILED",
                "WORKER_PING_FAILED",
                "CLEANUP_FAILED",
                "CLOSE_FAILED",
                "LISTENER_START_FAILED",
                "LISTENER_SUBSCRIBE_FAILED",
            ]
        );
    }

    /// The slots of two broker classes, as Python declares them
    /// (`clients/python/horsies/core/brokers/result_types.py`).
    #[test]
    fn a_class_has_python_s_slots_in_python_s_order() {
        let classes = <DatabaseOperationError as ErrorEnum>::ERROR_CATALOG.classes;
        let class = |name: &str| {
            classes
                .iter()
                .find(|class| class.type_name == name)
                .unwrap_or_else(|| panic!("no class {name}"))
        };
        let message = ErrorSlot::Field {
            name: "message",
            slot_type: SlotType::Str,
            repr: SlotRepr::Hidden,
        };
        assert_eq!(
            class("DatabaseOperationFailed").slots,
            [
                ErrorSlot::CodeSubset {
                    subset: "DatabaseOperationFailedCode"
                },
                message,
                ErrorSlot::Field {
                    name: "retryable",
                    slot_type: SlotType::Bool,
                    repr: SlotRepr::Shown,
                },
                ErrorSlot::Exception {
                    cause_type: ExceptionType::Exception
                },
            ]
        );
        assert_eq!(
            class("DatabaseIdempotencyKeyConflict").slots,
            [
                ErrorSlot::CodeMember {
                    member: "IDEMPOTENCY_KEY_CONFLICT"
                },
                ErrorSlot::NeverRetryable,
                message,
                ErrorSlot::Field {
                    name: "owner_task_id",
                    slot_type: SlotType::Uuid,
                    repr: SlotRepr::Shown,
                },
            ]
        );
        assert!(class("DatabaseOperationFailed")
            .doc
            .starts_with("A broker operation failed with a database, driver or connection error."));
    }

    /// The slots of three send classes, as Python declares them
    /// (`clients/python/horsies/core/models/task_send_types.py`).
    #[test]
    fn a_send_class_has_python_s_slots_in_python_s_order() {
        let classes = <TaskSendError as ErrorEnum>::ERROR_CATALOG.classes;
        let class = |name: &str| {
            classes
                .iter()
                .find(|class| class.type_name == name)
                .unwrap_or_else(|| panic!("no class {name}"))
        };
        let message = ErrorSlot::Field {
            name: "message",
            slot_type: SlotType::Str,
            repr: SlotRepr::Hidden,
        };
        assert_eq!(
            class("TaskSendEnqueueFailed").slots,
            [
                ErrorSlot::CodeMember {
                    member: "ENQUEUE_FAILED"
                },
                ErrorSlot::Field {
                    name: "task_id",
                    slot_type: SlotType::Uuid,
                    repr: SlotRepr::Shown,
                },
                ErrorSlot::Field {
                    name: "payload",
                    slot_type: SlotType::TaskSendPayload,
                    repr: SlotRepr::Hidden,
                },
                message,
                ErrorSlot::Field {
                    name: "retryable",
                    slot_type: SlotType::Bool,
                    repr: SlotRepr::Shown,
                },
                ErrorSlot::Exception {
                    cause_type: ExceptionType::ExceptionOrNoCause
                },
            ]
        );
        assert_eq!(
            class("TaskSendPayloadTooLarge").slots,
            [
                ErrorSlot::CodeMember {
                    member: "PAYLOAD_TOO_LARGE"
                },
                message,
                ErrorSlot::Field {
                    name: "size_bytes",
                    slot_type: SlotType::Int,
                    repr: SlotRepr::Shown,
                },
                ErrorSlot::Field {
                    name: "limit_bytes",
                    slot_type: SlotType::Int,
                    repr: SlotRepr::Shown,
                },
            ]
        );
        assert_eq!(
            class("TaskSendIdempotencyKeyConflict").slots,
            [
                ErrorSlot::CodeMember {
                    member: "IDEMPOTENCY_KEY_CONFLICT"
                },
                ErrorSlot::NeverRetryable,
                ErrorSlot::Field {
                    name: "task_id",
                    slot_type: SlotType::Uuid,
                    repr: SlotRepr::Shown,
                },
                ErrorSlot::Field {
                    name: "payload",
                    slot_type: SlotType::TaskSendPayload,
                    repr: SlotRepr::Hidden,
                },
                message,
                ErrorSlot::Field {
                    name: "owner_task_id",
                    slot_type: SlotType::Uuid,
                    repr: SlotRepr::Shown,
                },
            ]
        );
        let names: Vec<&str> = classes.iter().map(|class| class.type_name).collect();
        assert_eq!(
            names,
            [
                "TaskSendSuppressed",
                "TaskSendAsyncContext",
                "TaskSendValidationFailed",
                "TaskSendEnqueueFailed",
                "TaskSendPayloadMismatch",
                "TaskSendPayloadTooLarge",
                "TaskSendIdempotencyKeyConflict",
                "TaskSendReleaseLineNewer",
                "TaskSendReleaseLineSuperseded",
                "TaskSendReleaseLineNotYetAdvanced",
                "TaskSendReleaseLineMigrationFailed",
            ]
        );
    }

    /// The payload's values name the fields of its record, in the record's
    /// order, each in the value form of the field's type. The default class
    /// is its key, and forever is `None`.
    #[test]
    fn the_payload_values_are_the_fields_of_its_record() {
        let payload = |retention: crate::core::config::EnqueueRetention| TaskSendPayload {
            task_name: "report".to_owned(),
            queue: "default".to_owned(),
            priority: 50,
            input_json: r#"{"x":1}"#.to_owned(),
            sent_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            good_until: None,
            enqueue_delay_seconds: Some(30),
            task_options: None,
            idempotency_key: Some(crate::core::task::send_types::SentKey {
                key: "key".to_owned(),
                horizon: crate::KeyHorizon::from_days(1).expect("one day is a key horizon"),
            }),
            retention,
        };
        let defaulted = payload(crate::core::config::EnqueueRetention::Default);
        let values = defaulted.record_values();
        let names: Vec<&str> = values.iter().map(|field| field.name).collect();
        let record_names: Vec<&str> = TASK_SEND_PAYLOAD
            .fields
            .iter()
            .map(|field| field.name)
            .collect();
        assert_eq!(names, record_names);
        for (value, field) in values.iter().zip(TASK_SEND_PAYLOAD.fields) {
            let in_its_form = matches!(
                (&value.value, field.field_type),
                (RecordValue::Str(_), RecordFieldType::Str)
                    | (RecordValue::Int(_), RecordFieldType::Int)
                    | (RecordValue::DateTime(_), RecordFieldType::DateTime)
                    | (RecordValue::OptionalStr(_), RecordFieldType::OptionalStr)
                    | (RecordValue::OptionalInt(_), RecordFieldType::OptionalInt)
                    | (
                        RecordValue::OptionalDateTime(_),
                        RecordFieldType::OptionalDateTime
                    )
                    | (
                        RecordValue::OptionalRetentionClassKey(_),
                        RecordFieldType::OptionalRetentionClassKey
                    )
            );
            assert!(
                in_its_form,
                "{}: {:?} for {:?}",
                field.name, value.value, field.field_type
            );
        }
        assert_eq!(
            values.last().map(|field| &field.value),
            Some(&RecordValue::OptionalRetentionClassKey(Some(
                DEFAULT_RETENTION_CLASS_KEY.to_owned()
            )))
        );
        let forever = payload(crate::core::config::EnqueueRetention::Forever);
        assert_eq!(
            forever
                .record_values()
                .last()
                .map(|field| field.value.clone()),
            Some(RecordValue::OptionalRetentionClassKey(None))
        );
    }

    /// A dataclass refuses a field without a default after one with a
    /// default.
    #[test]
    fn a_record_field_with_a_default_follows_every_required_one() {
        for record in ERROR_RECORDS {
            let first_default = record
                .fields
                .iter()
                .position(|field| field.default != FieldDefault::Required)
                .unwrap_or(record.fields.len());
            assert!(
                record.fields[first_default..]
                    .iter()
                    .all(|field| field.default != FieldDefault::Required),
                "{}",
                record.type_name
            );
        }
    }

    /// A class that holds the payload record is in the record's module, so
    /// the module defines the record and imports nothing for it.
    #[test]
    fn the_payload_slot_is_in_the_module_of_the_payload_record() {
        for catalog in ERROR_CATALOGS {
            let holds_payload = catalog.classes.iter().any(|class| {
                class.slots.iter().any(|slot| {
                    matches!(
                        slot,
                        ErrorSlot::Field {
                            slot_type: SlotType::TaskSendPayload,
                            ..
                        }
                    )
                })
            });
            match holds_payload {
                true => assert_eq!(catalog.module, TASK_SEND_PAYLOAD.module),
                false => {}
            }
        }
    }

    /// Python's payload fields, in Python's order, with the default of the
    /// two that have one.
    #[test]
    fn the_payload_record_has_python_s_fields() {
        let fields: Vec<(&str, RecordFieldType, FieldDefault)> = TASK_SEND_PAYLOAD
            .fields
            .iter()
            .map(|field| (field.name, field.field_type, field.default))
            .collect();
        assert_eq!(
            fields,
            [
                ("task_name", RecordFieldType::Str, FieldDefault::Required),
                ("queue", RecordFieldType::Str, FieldDefault::Required),
                ("priority", RecordFieldType::Int, FieldDefault::Required),
                (
                    "input_json",
                    RecordFieldType::OptionalStr,
                    FieldDefault::Required
                ),
                ("sent_at", RecordFieldType::DateTime, FieldDefault::Required),
                (
                    "good_until",
                    RecordFieldType::OptionalDateTime,
                    FieldDefault::Required
                ),
                (
                    "enqueue_delay_seconds",
                    RecordFieldType::OptionalInt,
                    FieldDefault::Required
                ),
                (
                    "task_options",
                    RecordFieldType::OptionalStr,
                    FieldDefault::Required
                ),
                (
                    "idempotency_key",
                    RecordFieldType::OptionalStr,
                    FieldDefault::NoneValue
                ),
                (
                    "idempotency_key_horizon_micros",
                    RecordFieldType::OptionalInt,
                    FieldDefault::NoneValue
                ),
                (
                    "retention_class_key",
                    RecordFieldType::OptionalRetentionClassKey,
                    FieldDefault::DefaultRetentionClassKey
                ),
            ]
        );
    }

    /// The derive's class of a value is the class at the index of its
    /// variant, and its code is the class's code.
    #[test]
    fn a_value_names_its_class_and_its_code() {
        let failed = DatabaseOperationError::OperationFailed {
            code: DatabaseOperationFailedCode::CloseFailed,
            message: "close failed".to_owned(),
            retryable: true,
            cause: Box::new(crate::BrokerOperationSource::Broker(
                crate::BrokerError::ConnectionFailed("lost".to_owned()),
            )),
        };
        assert_eq!(failed.type_name(), "DatabaseOperationFailed");
        assert_eq!(failed.error_code(), crate::DatabaseErrorCode::CloseFailed);
        let conflict = DatabaseOperationError::IdempotencyKeyConflict {
            message: "held".to_owned(),
            owner_task_id: uuid::Uuid::nil(),
        };
        assert_eq!(conflict.type_name(), "DatabaseIdempotencyKeyConflict");
        assert_eq!(
            conflict.error_code(),
            crate::DatabaseErrorCode::IdempotencyKeyConflict
        );
    }

    const TASK: Uuid = Uuid::from_u128(0x3f9c_1a2b_4d5e_4f60_8a71_b2c3_d4e5_f607);

    /// The instance slots of `class`, by name, in order. The class values
    /// (`code` of one member, the fixed `retryable` of a class) are not
    /// instance slots.
    fn instance_slot_names(class: &ErrorClass) -> Vec<&'static str> {
        class
            .slots
            .iter()
            .filter_map(|slot| match slot {
                ErrorSlot::CodeMember { .. }
                | ErrorSlot::NeverRetryable
                | ErrorSlot::AlwaysRetryable => None,
                ErrorSlot::CodeSubset { .. } => Some("code"),
                ErrorSlot::Field { name, .. } => Some(*name),
                ErrorSlot::Exception { .. } => Some("cause"),
            })
            .collect()
    }

    /// Python's `TaskActionStoredDataInvalid`: the exception is
    /// `OutcomeDecodeError` with the decode error's text.
    #[test]
    fn stored_data_that_does_not_parse_builds_an_outcome_decode_error() {
        let cause = OutcomeDecodeError("observed_status NOT_KNOWN".to_owned());
        assert_eq!(
            cause.exception_value(),
            ExceptionValue::Generated {
                class: OUTCOME_DECODE_ERROR,
                text: "terminalization outcome decode failed: observed_status NOT_KNOWN".to_owned(),
            }
        );
    }

    /// The exception classes are Python's: `OutcomeDecodeError` with its
    /// doc, and no two classes share a name.
    #[test]
    fn the_exception_classes_are_named_once_with_python_s_doc() {
        let names: HashSet<&str> = EXCEPTION_CLASSES
            .iter()
            .map(|class| class.type_name)
            .collect();
        assert_eq!(names.len(), EXCEPTION_CLASSES.len());
        assert!(OUTCOME_DECODE_ERROR
            .doc
            .starts_with("The returned row does not satisfy the wire contract.\n\nNever raised"));
        assert_eq!(
            HISTORY_CONTRACT_ERROR.doc,
            "The database state violates an invariant this subsystem relies on."
        );
    }

    /// A refused connect, as the broker reports it.
    fn refused() -> BrokerError {
        BrokerError::ConnectionFailed("refused".to_owned())
    }

    // Deferred to workflow-engine and observability phases:
    // tests for TaskActionError, MonitoringQueryError, WorkflowHandleError, WorkflowError.

    /// A stored line above this build's line: the database admits a newer
    /// line.
    /// A recorded failure of migration 1031 of the advance from the line
    /// before this build's line to this build's line.
    fn migration_failure() -> crate::broker::release_line::ReleaseLineMigrationFailed {
        crate::broker::release_line::ReleaseLineMigrationFailed {
            from: crate::broker::release_line::ReleaseLine::from_stored(
                crate::RELEASE_LINE.as_sql() - 1,
            )
            .expect("the line before this build's line is a release line"),
            to: crate::RELEASE_LINE,
            own_line: crate::RELEASE_LINE,
            version: 1031,
            sqlstate: crate::SqlStateCode::parse("23505").expect("a SQLSTATE"),
            failure: "duplicate key value".to_owned(),
            failed_at: chrono::DateTime::UNIX_EPOCH,
        }
    }

    fn newer_stored_line() -> crate::broker::release_line::StoredLine {
        crate::broker::release_line::StoredLine::Stage(
            crate::broker::release_line::LineStage::Settled {
                line: crate::broker::release_line::ReleaseLine::from_stored(
                    crate::RELEASE_LINE.as_sql() + 1,
                )
                .expect("the next line is a release line"),
            },
        )
    }

    /// One value of each variant of the broker catalog, each built by the
    /// constructor of its code where it has one.
    fn every_broker_error() -> Vec<DatabaseOperationError> {
        vec![
            DatabaseOperationError::database_ping_failed(refused()),
            DatabaseOperationError::EnqueueFailed {
                message: "enqueue unconfirmed".to_owned(),
                retryable: true,
                cause: Box::new(BrokerCheckCause::Error(refused())),
            },
            DatabaseOperationError::PayloadMismatch {
                message: "payload mismatch".to_owned(),
            },
            DatabaseOperationError::IdempotencyKeyConflict {
                message: "held".to_owned(),
                owner_task_id: TASK,
            },
            DatabaseOperationError::task_info_invalid_json(
                TASK,
                &"history result digest is absent",
                BrokerCheckCause::Check,
            ),
            DatabaseOperationError::InvalidTaskOptions {
                message: "options refused".to_owned(),
                cause: BrokerRefusalCause::Check,
            },
            DatabaseOperationError::invalid_input(
                "limit must be positive when set, got 0".to_owned(),
            ),
            DatabaseOperationError::AsyncContext {
                message: "sync call inside a loop".to_owned(),
            },
            DatabaseOperationError::ListenerDisabled {
                message: "no listener".to_owned(),
            },
            DatabaseOperationError::WaitInsideTask {
                message: "wait inside a task".to_owned(),
            },
            DatabaseOperationError::ReleaseLineNotYetAdvanced {
                message: "the database does not admit this line yet".to_owned(),
                stored: crate::broker::release_line::StoredLine::NoSchema,
                own_line: crate::RELEASE_LINE,
            },
            DatabaseOperationError::ReleaseLineNewer {
                message: "the database is at a newer line".to_owned(),
                stored: newer_stored_line(),
                own_line: crate::RELEASE_LINE,
            },
            DatabaseOperationError::ReleaseLineSuperseded {
                message: "an advance away from this line runs".to_owned(),
                own_line: crate::RELEASE_LINE,
                to_line: crate::broker::release_line::ReleaseLine::from_stored(
                    crate::RELEASE_LINE.as_sql() + 1,
                )
                .expect("the next line is a release line"),
            },
            {
                let failed = migration_failure();
                DatabaseOperationError::ReleaseLineMigrationFailed {
                    message: failed.to_string(),
                    from_line: failed.from,
                    to_line: failed.to,
                    own_line: failed.own_line,
                    version: failed.version,
                    sqlstate: failed.sqlstate,
                    failure: failed.failure,
                    failed_at: failed.failed_at,
                }
            },
        ]
    }

    /// The values of each broker error name the instance slots of its
    /// class, in the class's order, and the values cover every class.
    #[test]
    fn the_values_of_each_broker_error_name_the_instance_slots_of_its_class() {
        let catalog = <DatabaseOperationError as ErrorEnum>::ERROR_CATALOG;
        let errors = every_broker_error();
        for error in &errors {
            let class = catalog
                .classes
                .iter()
                .find(|class| class.type_name == error.type_name())
                .unwrap_or_else(|| panic!("no class {}", error.type_name()));
            let names: Vec<&str> = error.slot_values().iter().map(|slot| slot.name).collect();
            assert_eq!(names, instance_slot_names(class), "{}", class.type_name);
        }
        let covered: HashSet<&str> = errors.iter().map(|error| error.type_name()).collect();
        let classes: HashSet<&str> = catalog
            .classes
            .iter()
            .map(|class| class.type_name)
            .collect();
        assert_eq!(covered, classes);
    }

    /// Python 0.7's `DatabaseOperationFailed` of a failed database ping: the
    /// code as a member of the subset, Python's message, the retry rule of
    /// the broker error, and the core's class of the broker error with its
    /// own text.
    #[test]
    fn a_failed_operation_gives_its_code_its_message_and_the_exception_of_its_source() {
        let failed = DatabaseOperationError::database_ping_failed(refused());
        assert_eq!(
            failed.slot_values(),
            vec![
                SlotValue {
                    name: "code",
                    value: SlotData::CodeMember {
                        catalog: <crate::DatabaseErrorCode as CodeEnum>::CATALOG,
                        value: "DATABASE_PING_FAILED",
                    },
                },
                SlotValue {
                    name: "message",
                    value: SlotData::Str("ping_database failed: connection failed: refused"),
                },
                SlotValue {
                    name: "retryable",
                    value: SlotData::Bool(true),
                },
                SlotValue {
                    name: "cause",
                    value: SlotData::Exception(ExceptionValue::CoreFailure {
                        text: "connection failed: refused".to_owned(),
                        retryable: true,
                        cause: FailureCause::Connection,
                    }),
                },
            ]
        );
    }

    /// The exception of each source that is not a broker error: the core's
    /// class of its cause, with the source's own text and its retry rule.
    #[test]
    fn each_source_builds_the_core_class_of_its_cause() {
        let moved = DatabaseOperationError::task_info_query_failed(
            TASK,
            BrokerOperationSource::TaskInfoMoved {
                task_id: TASK,
                passes: 3,
            },
        );
        assert_eq!(
            moved.message(),
            format!(
                "get_task_info failed for {TASK}: task {TASK} was absent from the live table \
                 and live in the history read on 3 passes in a row"
            )
        );
        assert!(moved.retryable());
        let cause = FailureCause::PreconditionFailed;
        let DatabaseOperationError::OperationFailed { cause: source, .. } = &moved else {
            panic!("a failed read gives OperationFailed");
        };
        assert_eq!(
            source.exception_value(),
            ExceptionValue::CoreFailure {
                text: source.to_string(),
                retryable: moved.retryable(),
                cause: cause.clone(),
            }
        );
        assert_eq!(moved.failure_cause(), cause);
    }

    /// A check of the core gives `NoCause()`; an error that refused the
    /// value gives the core's class of its cause.
    #[test]
    fn a_check_gives_no_cause_and_an_error_gives_its_class() {
        let refused_argument = DatabaseOperationError::invalid_input(
            "limit must be positive when set, got 0".to_owned(),
        );
        assert_eq!(
            refused_argument.slot_values(),
            vec![
                SlotValue {
                    name: "message",
                    value: SlotData::Str("limit must be positive when set, got 0"),
                },
                SlotValue {
                    name: "cause",
                    value: SlotData::Exception(ExceptionValue::NoCause),
                },
            ]
        );
        assert_eq!(
            refused_argument.failure_cause(),
            FailureCause::PreconditionFailed
        );
        let parse_error =
            serde_json::from_str::<serde_json::Value>("{").expect_err("the text is not JSON");
        let unreadable = DatabaseOperationError::task_info_invalid_json(
            TASK,
            &"serialization error",
            BrokerCheckCause::Error(BrokerError::Serialization(parse_error)),
        );
        let DatabaseOperationError::InvalidJsonPayload { cause, .. } = &unreadable else {
            panic!("a stored value that does not parse gives InvalidJsonPayload");
        };
        assert!(matches!(
            cause.exception_value(),
            ExceptionValue::CoreFailure {
                retryable: false,
                cause: FailureCause::ContractViolation,
                ..
            }
        ));
        assert_eq!(unreadable.failure_cause(), FailureCause::ContractViolation);
        assert_eq!(
            unreadable.message(),
            format!("get_task_info failed for {TASK}: serialization error")
        );
    }

    /// The task name of the enqueue tests.
    const SENT_TASK: &str = "send.task";

    /// The values of a refused or failed enqueue: its class, its message
    /// and the exception of its cause.
    fn enqueue_values(error: &DatabaseOperationError) -> (&'static str, &str, ExceptionValue) {
        let exception = match error.slot_values().pop() {
            Some(SlotValue {
                name: "cause",
                value: SlotData::Exception(exception),
            }) => exception,
            other => panic!("{} ends with {other:?}", error.type_name()),
        };
        (error.type_name(), error.message(), exception)
    }

    /// Python's refusal of a send before any statement: the code of the
    /// refused part, Python's message of a rule of the version-1
    /// command or of the scoped idempotency key, and the cause that
    /// Python's broker gave: the reader's `SerializationError`, `NoCause()`
    /// for a rule that refused a value that reads, the rule's `ValueError`.
    #[test]
    fn an_enqueue_refusal_has_the_code_of_its_part_and_python_s_cause() {
        use crate::broker::{EnqueueRefusal, EnqueueRefusalCause};
        use crate::core::history::enqueue::SendPart;

        let serialization = |text: &str| ExceptionValue::ClientClass {
            class: ClientExceptionClass::SerializationError,
            text: text.to_owned(),
        };
        let value_error = |text: &str| ExceptionValue::ClientClass {
            class: ClientExceptionClass::ValueError,
            text: text.to_owned(),
        };
        for (part, class, code) in [
            (
                SendPart::Input,
                "DatabaseInvalidInput",
                crate::DatabaseErrorCode::InvalidInput,
            ),
            (
                SendPart::TaskOptions,
                "DatabaseInvalidTaskOptions",
                crate::DatabaseErrorCode::InvalidTaskOptions,
            ),
        ] {
            let cases = [
                (
                    EnqueueRefusalCause::JsonUnreadable("trailing characters".to_owned()),
                    "enqueue contract violation: the text was refused",
                    serialization("trailing characters"),
                ),
                (
                    EnqueueRefusalCause::RuleRefused,
                    "enqueue contract violation: the text was refused",
                    ExceptionValue::NoCause,
                ),
                (
                    EnqueueRefusalCause::CommandRuleRefused(
                        "priority must be between 1 and 100".to_owned(),
                    ),
                    "enqueue input refused for send.task: priority must be between 1 and 100",
                    value_error("priority must be between 1 and 100"),
                ),
                (
                    EnqueueRefusalCause::KeyRuleRefused(
                        "idempotency key must be non-empty".to_owned(),
                    ),
                    "idempotency key refused for send.task: idempotency key must be non-empty",
                    value_error("idempotency key must be non-empty"),
                ),
            ];
            for (cause, message, exception) in cases {
                let refusal = EnqueueRefusal {
                    part,
                    message: "the text was refused".to_owned(),
                    cause,
                };
                let refused = DatabaseOperationError::enqueue_error(
                    SENT_TASK,
                    BrokerError::EnqueueContract(refusal.clone()),
                );
                assert_eq!(
                    enqueue_values(&refused),
                    (class, message, exception),
                    "{refusal:?}"
                );
                assert_eq!(refused.code(), code, "{refusal:?}");
                assert!(!refused.retryable(), "{refusal:?}");
                assert_eq!(refused.failure_cause(), FailureCause::PreconditionFailed);
                assert!(std::error::Error::source(&refused).is_none());
            }
        }
    }

    /// Python's `EnqueueCommandV1` refuses an empty retention class key with
    /// its rule; a key that is not empty and that no class derives reached
    /// the CHECK of the insert in Python and failed the enqueue, not
    /// retryable. The exception of that failure is the core's class of the
    /// refusal, with the refusal's own text.
    #[test]
    fn an_empty_retention_key_is_invalid_input_and_an_underived_one_a_failed_enqueue() {
        let empty = DatabaseOperationError::enqueue_error(
            SENT_TASK,
            BrokerError::EnqueueContract(crate::broker::EnqueueRefusal::empty_retention_class_key()),
        );
        assert_eq!(
            enqueue_values(&empty),
            (
                "DatabaseInvalidInput",
                "enqueue input refused for send.task: retention_class_key must be non-empty",
                ExceptionValue::ClientClass {
                    class: ClientExceptionClass::ValueError,
                    text: "retention_class_key must be non-empty".to_owned(),
                },
            )
        );

        let refused_key = crate::EnqueueRetention::from_class_key("standard_0d")
            .expect_err("a period of 0 days is below the bounds");
        let refused_text = refused_key.to_string();
        let underived = DatabaseOperationError::enqueue_error(
            SENT_TASK,
            BrokerError::RetentionClassKey(refused_key),
        );
        let message = format!("Failed to enqueue task send.task: {refused_text}");
        assert!(
            message.starts_with(
                "Failed to enqueue task send.task: retention class key \"standard_0d\""
            ),
            "{message}"
        );
        assert_eq!(
            enqueue_values(&underived),
            (
                "DatabaseEnqueueFailed",
                message.as_str(),
                ExceptionValue::CoreFailure {
                    text: refused_text,
                    retryable: false,
                    cause: FailureCause::PreconditionFailed,
                },
            )
        );
        assert!(!underived.retryable());
    }

    /// A value that does not serialize refuses a fact of the call:
    /// `INVALID_INPUT` with the error's text and `NoCause()`.
    #[test]
    fn an_unserializable_value_is_invalid_input_with_no_cause() {
        let parse_error =
            serde_json::from_str::<serde_json::Value>("{").expect_err("the text is not JSON");
        let error = BrokerError::Serialization(parse_error);
        let text = error.to_string();
        let refused = DatabaseOperationError::enqueue_error(SENT_TASK, error);
        assert_eq!(
            enqueue_values(&refused),
            (
                "DatabaseInvalidInput",
                text.as_str(),
                ExceptionValue::NoCause
            )
        );
        assert!(!refused.retryable(), "{text}");
    }

    /// A task id that holds another command is `PAYLOAD_MISMATCH` with the
    /// error's text; a key that another task holds is
    /// `IDEMPOTENCY_KEY_CONFLICT` with Python's text and the owner.
    #[test]
    fn a_payload_mismatch_and_a_key_conflict_keep_the_error_s_text_and_the_owner() {
        let mismatch = DatabaseOperationError::enqueue_error(
            SENT_TASK,
            BrokerError::PayloadMismatch { task_id: TASK },
        );
        assert_eq!(mismatch.type_name(), "DatabasePayloadMismatch");
        assert_eq!(
            mismatch.slot_values(),
            vec![SlotValue {
                name: "message",
                value: SlotData::Str(&format!(
                    "payload mismatch for task_id {TASK}: the existing task has a different \
                     command or idempotency key"
                )),
            }]
        );
        assert!(!mismatch.retryable());

        let owner = Uuid::from_u128(0x0198_c0de_0000_7000_8000_0000_0000_00ff);
        let conflict = DatabaseOperationError::enqueue_error(
            SENT_TASK,
            BrokerError::IdempotencyKeyConflict {
                task_name: SENT_TASK.to_owned(),
                task_id: owner,
            },
        );
        assert_eq!(conflict.type_name(), "DatabaseIdempotencyKeyConflict");
        assert_eq!(
            conflict.slot_values(),
            vec![
                SlotValue {
                    name: "message",
                    value: SlotData::Str(&format!(
                        "idempotency key for send.task is reserved by task {owner} with a \
                         different command"
                    )),
                },
                SlotValue {
                    name: "owner_task_id",
                    value: SlotData::Uuid(owner),
                },
            ]
        );
        assert!(!conflict.retryable());
    }

    /// Python's broker found a conflicting row gone before the compare by a
    /// data check: `ENQUEUE_FAILED` with Python's text, not retryable, and
    /// `NoCause()`.
    #[test]
    fn a_conflict_whose_row_was_gone_is_a_failed_enqueue_with_no_cause() {
        let gone = DatabaseOperationError::enqueue_error(
            SENT_TASK,
            BrokerError::EnqueueConflictUnverifiable {
                task_id: TASK,
                task_name: SENT_TASK.to_owned(),
            },
        );
        let message = format!(
            "task_id {TASK} conflict detected but row disappeared before verification for \
             send.task; cannot verify payload identity"
        );
        assert_eq!(
            enqueue_values(&gone),
            (
                "DatabaseEnqueueFailed",
                message.as_str(),
                ExceptionValue::NoCause
            )
        );
        assert!(!gone.retryable());
        assert_eq!(gone.failure_cause(), FailureCause::PreconditionFailed);
    }

    /// Every other error of an enqueue is `ENQUEUE_FAILED` with Python's
    /// message (`Failed to enqueue task <name>: <error>`), the error's retry
    /// rule, and the core's class of the error with its own text.
    #[test]
    fn another_enqueue_error_is_a_failed_enqueue_with_python_s_message_and_its_class() {
        let cases = [
            (refused(), FailureCause::Connection, true),
            (
                BrokerError::Statement(crate::db::StatementFailure::NotSent {
                    statement: "enqueue_task",
                    cause: crate::db::NotSentCause::Checkout(
                        crate::db::CheckoutFailure::TimedOut {
                            role: crate::db::PoolRole::Main,
                            waited: std::time::Duration::from_secs(30),
                        },
                    ),
                }),
                FailureCause::Connection,
                true,
            ),
            (
                BrokerError::ClaimContract("ordinality 3 has no answer".to_owned()),
                FailureCause::ContractViolation,
                false,
            ),
        ];
        for (error, cause, retryable) in cases {
            let text = error.to_string();
            let failed = DatabaseOperationError::enqueue_error(SENT_TASK, error);
            let message = format!("Failed to enqueue task send.task: {text}");
            assert_eq!(
                failed.slot_values(),
                vec![
                    SlotValue {
                        name: "message",
                        value: SlotData::Str(&message),
                    },
                    SlotValue {
                        name: "retryable",
                        value: SlotData::Bool(retryable),
                    },
                    SlotValue {
                        name: "cause",
                        value: SlotData::Exception(ExceptionValue::CoreFailure {
                            text: text.clone(),
                            retryable,
                            cause: cause.clone(),
                        }),
                    },
                ],
                "{text}"
            );
            assert_eq!(failed.type_name(), "DatabaseEnqueueFailed");
            assert_eq!(failed.failure_cause(), cause, "{text}");
            assert!(std::error::Error::source(&failed).is_some());
        }
    }

    /// The cause of a refusal builds Python's exception of it: `NoCause()`
    /// for a check, `SerializationError` with the reader's text, and
    /// `ValueError` with the rule's text.
    #[test]
    fn a_refusal_cause_builds_python_s_exception_of_it() {
        assert_eq!(
            BrokerRefusalCause::Check.exception_value(),
            ExceptionValue::NoCause
        );
        assert_eq!(
            BrokerRefusalCause::JsonUnreadable("expected value".to_owned()).exception_value(),
            ExceptionValue::ClientClass {
                class: ClientExceptionClass::SerializationError,
                text: "expected value".to_owned(),
            }
        );
        assert_eq!(
            BrokerRefusalCause::ValueRule("task_name must be non-empty".to_owned())
                .exception_value(),
            ExceptionValue::ClientClass {
                class: ClientExceptionClass::ValueError,
                text: "task_name must be non-empty".to_owned(),
            }
        );
    }

    /// One value of the send classes that have a fixed `retryable`.
    fn fixed_send_errors() -> Vec<TaskSendError> {
        let payload = || {
            Box::new(TaskSendPayload {
                task_name: "report".to_owned(),
                queue: "default".to_owned(),
                priority: 50,
                input_json: "{}".to_owned(),
                sent_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                good_until: None,
                enqueue_delay_seconds: None,
                task_options: None,
                idempotency_key: None,
                retention: crate::core::config::EnqueueRetention::Default,
            })
        };
        vec![
            TaskSendError::AsyncContext {
                task_id: TASK,
                payload: payload(),
                message: "blocking send on a runtime thread".to_owned(),
            },
            TaskSendError::IdempotencyKeyConflict {
                task_id: TASK,
                payload: payload(),
                message: "the key is held".to_owned(),
                owner_task_id: TASK,
            },
            TaskSendError::ReleaseLineNewer {
                task_id: TASK,
                payload: payload(),
                message: "the database admits a newer line".to_owned(),
                stored: newer_stored_line(),
                own_line: crate::RELEASE_LINE,
            },
            TaskSendError::ReleaseLineSuperseded {
                task_id: TASK,
                payload: payload(),
                message: "an advance away from this line runs".to_owned(),
                own_line: crate::RELEASE_LINE,
                to_line: crate::broker::release_line::ReleaseLine::from_stored(
                    crate::RELEASE_LINE.as_sql() + 1,
                )
                .expect("the next line is a release line"),
            },
            TaskSendError::ReleaseLineNotYetAdvanced {
                task_id: TASK,
                payload: payload(),
                message: "the database does not admit this line yet".to_owned(),
                stored: crate::broker::release_line::StoredLine::NoSchema,
                own_line: crate::RELEASE_LINE,
            },
            {
                let failed = migration_failure();
                TaskSendError::ReleaseLineMigrationFailed {
                    task_id: TASK,
                    payload: payload(),
                    message: failed.to_string(),
                    from_line: failed.from,
                    to_line: failed.to,
                    own_line: failed.own_line,
                    version: failed.version,
                    sqlstate: failed.sqlstate,
                    failure: failed.failure,
                    failed_at: failed.failed_at,
                }
            },
        ]
    }

    /// The `retryable` of each class that fixes it is the value of the retry
    /// function of the enum that raises the class, and every class that fixes
    /// it is checked. A class whose text says a repeat can succeed has
    /// `retryable = True`; a class whose success needs a change outside the
    /// call (a row that appears, data that an operator repairs) has `False`.
    #[test]
    fn the_fixed_retryable_of_each_class_is_the_retry_function_of_its_values() {
        let mut by_class: Vec<(&'static str, bool)> = Vec::new();
        by_class.extend(
            every_broker_error()
                .iter()
                .map(|error| (error.type_name(), error.retryable())),
        );
        by_class.extend(
            fixed_send_errors()
                .iter()
                .map(|error| (error.type_name(), error.retryable())),
        );

        let mut checked = 0_usize;
        for catalog in ERROR_CATALOGS {
            for class in catalog.classes {
                let fixed = class.slots.iter().find_map(|slot| match slot {
                    ErrorSlot::NeverRetryable => Some(false),
                    ErrorSlot::AlwaysRetryable => Some(true),
                    ErrorSlot::CodeMember { .. }
                    | ErrorSlot::CodeSubset { .. }
                    | ErrorSlot::Field { .. }
                    | ErrorSlot::Exception { .. } => None,
                });
                let Some(flag) = fixed else { continue };
                let values: Vec<bool> = by_class
                    .iter()
                    .filter(|(name, _)| *name == class.type_name)
                    .map(|(_, retryable)| *retryable)
                    .collect();
                assert!(!values.is_empty(), "no value of {}", class.type_name);
                assert!(
                    values.iter().all(|retryable| *retryable == flag),
                    "{}: the flag is {flag}, the retry function gives {values:?}",
                    class.type_name
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 18);
    }
}
