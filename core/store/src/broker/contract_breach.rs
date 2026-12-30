//! A stored row, or an answer of the database, that breaks the contract of its
//! reader: what it is about, and what is wrong with it.
//!
//! The same read meets a breach again, so no retry clears it. It is a fact about
//! one row or one statement. An error of another kind is never put into it as a
//! text: a failed statement keeps its own type, which says whether its cause can
//! clear.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Display;

/// A breach: its subject and its kind.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{subject} {kind}")]
pub struct ContractBreach {
    /// The row, the run or the statement, with its id or its name.
    subject: String,
    kind: BreachKind,
}

/// What is wrong with the subject of a breach. Each text goes on from the
/// subject: "task run 7" "has no row in perennial_task_runs_c1".
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BreachKind {
    /// A row that must be there is not.
    #[error("has no row in {place}")]
    RowMissing { place: String },
    /// The partition that must hold its row does not exist.
    #[error("belongs to the partition {leaf}, which does not exist")]
    PartitionMissing { leaf: String },
    /// A fact that the state of the row promises is not there.
    #[error("has no {fact}")]
    FactMissing { fact: String },
    /// A stored code or number is outside the closed set of its column.
    #[error("has the {column} {found}, outside its CHECK")]
    OutsideItsSet { column: &'static str, found: String },
    /// Its retention class has no registry row.
    #[error("names the retention class {retention_class_id}, which is not registered")]
    ClassNotRegistered { retention_class_id: i16 },
    /// Stored bytes or a stored text do not decode into the type of the reader.
    #[error("does not decode: {cause}")]
    DoesNotDecode { cause: String },
    /// A value that Perennial made does not encode.
    #[error("does not encode: {cause}")]
    DoesNotEncode { cause: String },
    /// Two facts exclude each other, or a statement gave an answer that it never
    /// gives.
    #[error("breaks its contract: {what}")]
    Impossible { what: String },
}

impl ContractBreach {
    /// `subject` has no row in `place`, where one must be. Pure.
    pub fn row_missing(subject: impl Display, place: impl Display) -> Self {
        Self::of(
            subject,
            BreachKind::RowMissing {
                place: place.to_string(),
            },
        )
    }

    /// The partition `leaf`, which must hold the row of `subject`, does not
    /// exist. Pure.
    pub fn partition_missing(subject: impl Display, leaf: impl Display) -> Self {
        Self::of(
            subject,
            BreachKind::PartitionMissing {
                leaf: leaf.to_string(),
            },
        )
    }

    /// `subject` lacks `fact`, which its state promises. Pure.
    pub fn fact_missing(subject: impl Display, fact: impl Display) -> Self {
        Self::of(
            subject,
            BreachKind::FactMissing {
                fact: fact.to_string(),
            },
        )
    }

    /// The `column` of `subject` holds `found`, which its CHECK does not allow.
    /// Pure.
    pub fn outside_its_set(
        subject: impl Display,
        column: &'static str,
        found: impl Display,
    ) -> Self {
        Self::of(
            subject,
            BreachKind::OutsideItsSet {
                column,
                found: found.to_string(),
            },
        )
    }

    /// `subject` names a retention class with no registry row. Pure.
    pub fn class_not_registered(subject: impl Display, retention_class_id: i16) -> Self {
        Self::of(
            subject,
            BreachKind::ClassNotRegistered { retention_class_id },
        )
    }

    /// The stored form of `subject` does not decode, for `cause`. Pure.
    pub fn does_not_decode(subject: impl Display, cause: impl Display) -> Self {
        Self::of(
            subject,
            BreachKind::DoesNotDecode {
                cause: cause.to_string(),
            },
        )
    }

    /// The value `subject` does not encode, for `cause`. Pure.
    pub fn does_not_encode(subject: impl Display, cause: impl Display) -> Self {
        Self::of(
            subject,
            BreachKind::DoesNotEncode {
                cause: cause.to_string(),
            },
        )
    }

    /// `subject` is in a state that cannot be, or a statement answered what it
    /// never answers. Pure.
    pub fn impossible(subject: impl Display, what: impl Display) -> Self {
        Self::of(
            subject,
            BreachKind::Impossible {
                what: what.to_string(),
            },
        )
    }

    fn of(subject: impl Display, kind: BreachKind) -> Self {
        Self {
            subject: subject.to_string(),
            kind,
        }
    }

    /// The row, the run or the statement that the breach is about.
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// What is wrong with it.
    pub fn kind(&self) -> &BreachKind {
        &self.kind
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each kind reads as one sentence with its subject first.
    #[test]
    fn a_breach_names_its_subject_and_what_is_wrong_with_it() {
        let run = "task run 7";
        for (breach, text) in [
            (
                ContractBreach::row_missing(run, "perennial_task_runs_c1"),
                "task run 7 has no row in perennial_task_runs_c1",
            ),
            (
                ContractBreach::partition_missing(run, "perennial_task_runs_c1"),
                "task run 7 belongs to the partition perennial_task_runs_c1, which does not exist",
            ),
            (
                ContractBreach::fact_missing(run, "end time"),
                "task run 7 has no end time",
            ),
            (
                ContractBreach::outside_its_set(run, "origin", 12),
                "task run 7 has the origin 12, outside its CHECK",
            ),
            (
                ContractBreach::class_not_registered(run, 3),
                "task run 7 names the retention class 3, which is not registered",
            ),
            (
                ContractBreach::does_not_decode("graph shape 4", "no end rule"),
                "graph shape 4 does not decode: no end rule",
            ),
            (
                ContractBreach::does_not_encode("the output of a run", "a NaN"),
                "the output of a run does not encode: a NaN",
            ),
            (
                ContractBreach::impossible("the arrival at run limit 2", "it answered no row"),
                "the arrival at run limit 2 breaks its contract: it answered no row",
            ),
        ] {
            assert_eq!(breach.to_string(), text);
        }
    }
}
