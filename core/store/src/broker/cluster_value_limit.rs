//! The stored value limit of the cluster settings row: the one place that turns
//! its two columns into a number of bytes.

use tokio_postgres::Row;

use crate::broker::core_rows::column;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::TypedStatement;
use perennial_core_model::core::declarations::StoredValueLimitDeclaration;
use perennial_core_model::core::defaults::{STORED_VALUE_MAXIMUM, STORED_VALUE_MIN_BYTES};

/// The columns of the limit, for the select list of a statement that names
/// `perennial_cluster_settings` as `$settings`. [`cluster_value_limit`] reads them.
macro_rules! value_limit_columns {
    ($settings:literal) => {
        concat!(
            $settings,
            ".stored_value_limit_kind, ",
            $settings,
            ".stored_value_limit"
        )
    };
}
pub(crate) use value_limit_columns;

/// The condition that `$bytes` is inside the limit of the settings row `$settings`.
/// The largest storable value (kind 2) needs no comparison: the preparation of a
/// value refuses one above `STORED_VALUE_MAXIMUM` of this build.
macro_rules! within_value_limit {
    ($bytes:literal, $settings:literal) => {
        concat!(
            "(",
            $settings,
            ".stored_value_limit_kind = 2 OR ",
            $bytes,
            " <= ",
            $settings,
            ".stored_value_limit)"
        )
    };
}
pub(crate) use within_value_limit;

/// The stored value limit of the cluster, as its settings row holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterValueLimit {
    /// The limit in bytes, at most `STORED_VALUE_MAXIMUM`.
    Registered { bytes: usize },
    /// The cluster has no settings row: no worker registered yet.
    NoSettingsRow,
}

/// The limit in `row`, an answer of `statement` with the columns of
/// `value_limit_columns!`. Pure.
///
/// Errors: a column that does not decode, or as [`cluster_value_limit_of`].
pub fn cluster_value_limit(
    row: &Row,
    statement: &TypedStatement,
) -> Result<ClusterValueLimit, RowDecodeError> {
    let kind = column(row, statement, "stored_value_limit_kind")?;
    let stored = column(row, statement, "stored_value_limit")?;
    cluster_value_limit_of(statement.name(), kind, stored)
}

/// The choice that the last worker registered, in `row`: an answer of `statement`
/// with the columns of `value_limit_columns!` and a settings row. Pure.
///
/// Errors: a column that does not decode, or as [`cluster_value_limit_of`].
pub fn declared_value_limit(
    row: &Row,
    statement: &TypedStatement,
) -> Result<StoredValueLimitDeclaration, RowDecodeError> {
    let kind: i16 = column(row, statement, "stored_value_limit_kind")?;
    let stored = column(row, statement, "stored_value_limit")?;
    declared_of(statement.name(), kind, stored)
}

/// The limit of the columns `kind` and `stored`, read by `statement`. Both are none
/// when a left join found no settings row. Pure.
///
/// Errors: [`RowDecodeError::Shape`] for columns that the CHECKs of
/// `perennial_cluster_settings` refuse: a kind that this build does not know, bytes
/// that do not fit their kind, or bytes outside
/// `STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM`.
pub(crate) fn cluster_value_limit_of(
    statement: &'static str,
    kind: Option<i16>,
    stored: Option<i64>,
) -> Result<ClusterValueLimit, RowDecodeError> {
    let bytes = match (kind, stored) {
        (None, None) => return Ok(ClusterValueLimit::NoSettingsRow),
        (None, Some(_)) => return Err(wrong_shape(statement, kind, stored)),
        (Some(kind), stored) => declared_of(statement, kind, stored)?.bytes(),
    };
    let in_range = u64::try_from(bytes)
        .is_ok_and(|bytes| (STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM as u64).contains(&bytes));
    match (in_range, usize::try_from(bytes)) {
        (true, Ok(bytes)) => Ok(ClusterValueLimit::Registered { bytes }),
        (true, Err(_)) | (false, _) => Err(RowDecodeError::Shape {
            statement,
            reason: format!(
                "the stored value limit of the cluster is {bytes} bytes, outside \
                 {STORED_VALUE_MIN_BYTES}..={STORED_VALUE_MAXIMUM} (CHECK \
                 perennial_cluster_settings_stored_value_limit_range)"
            ),
        }),
    }
}

/// The choice of the columns of a settings row. Pure.
///
/// Errors: [`RowDecodeError::Shape`] for a kind that this build does not know, or
/// bytes that do not fit their kind.
fn declared_of(
    statement: &'static str,
    kind: i16,
    stored: Option<i64>,
) -> Result<StoredValueLimitDeclaration, RowDecodeError> {
    match (kind, stored) {
        (StoredValueLimitDeclaration::KIND_AT_MOST_BYTES, Some(bytes)) => {
            Ok(StoredValueLimitDeclaration::AtMostBytes(bytes))
        }
        (StoredValueLimitDeclaration::KIND_LARGEST_STORABLE, None) => {
            Ok(StoredValueLimitDeclaration::LargestStorable)
        }
        (_, _) => Err(wrong_shape(statement, Some(kind), stored)),
    }
}

fn wrong_shape(statement: &'static str, kind: Option<i16>, stored: Option<i64>) -> RowDecodeError {
    RowDecodeError::Shape {
        statement,
        reason: format!(
            "the stored value limit of the cluster has the kind {kind:?} and the bytes \
             {stored:?}: kind 1 has bytes, and kind 2 has none"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMUM: i64 = STORED_VALUE_MIN_BYTES as i64;
    const MAXIMUM: i64 = STORED_VALUE_MAXIMUM as i64;

    fn registered(bytes: usize) -> ClusterValueLimit {
        ClusterValueLimit::Registered { bytes }
    }

    #[test]
    fn a_limit_in_bytes_reads_as_its_bytes() {
        for stored in [MINIMUM, 8_388_608, MAXIMUM] {
            let read = cluster_value_limit_of("read", Some(1), Some(stored)).expect("in its range");
            assert_eq!(read, registered(usize::try_from(stored).expect("a size")));
        }
    }

    #[test]
    fn the_largest_storable_value_reads_as_the_ceiling_of_this_build() {
        let read = cluster_value_limit_of("read", Some(2), None).expect("a known kind");
        assert_eq!(read, registered(STORED_VALUE_MAXIMUM));
    }

    #[test]
    fn no_settings_row_is_its_own_answer() {
        let read = cluster_value_limit_of("read", None, None).expect("no row");
        assert_eq!(read, ClusterValueLimit::NoSettingsRow);
    }

    #[test]
    fn columns_that_the_checks_refuse_are_a_shape_error_and_never_another_limit() {
        let outside = [i64::MIN, -1, 0, 1, MINIMUM - 1, MAXIMUM + 1, i64::MAX];
        let wrong_bytes = outside.map(|bytes| (Some(1), Some(bytes)));
        let wrong_shapes = [
            (Some(1), None),
            (Some(2), Some(MAXIMUM)),
            (Some(3), None),
            (Some(0), Some(MINIMUM)),
            (None, Some(MINIMUM)),
        ];
        for (kind, stored) in wrong_bytes.into_iter().chain(wrong_shapes) {
            assert!(
                matches!(
                    cluster_value_limit_of("read", kind, stored),
                    Err(RowDecodeError::Shape {
                        statement: "read",
                        ..
                    })
                ),
                "{kind:?} {stored:?} must be refused"
            );
        }
    }
}
