//! The build variants of the fault harness: a build of another release line
//! next to the build under test, so that one fault run holds the builds of
//! two lines (`faults/tier1`, the release-line rows).
//!
//! - The variant is read at compile time from the environment variable
//!   `HORSIES_FAULT_HARNESS_BUILD`. Unset, the build has the committed
//!   release line (`core/contract/release_line`) and the embedded migration
//!   chain: every published build is this one.
//! - A variant changes two facts and nothing else: the release line of the
//!   build ([`crate::broker::release_line::RELEASE_LINE`]), and one migration
//!   that it appends to the chain (`FAULT_HARNESS_MIGRATION` in
//!   `broker::migrations`).
//! - A build without debug assertions that carries a variant fails to
//!   compile. Every published artifact (the PyPI wheels, the npm addons,
//!   the binaries) is a release-profile build, so no published build can
//!   carry a variant; crates.io gets the source, which carries none. An
//!   unknown value fails to compile.

/// The build variant of this build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FaultHarnessBuild {
    /// The variable is unset: the committed release line and the embedded
    /// chain. Every published build.
    Committed,
    /// `next-line`: the committed line + 1; the chain unchanged. A contract
    /// change with no SQL migration.
    NextLine,
    /// `next-line-exclusive-migration`: the committed line + 1, and one
    /// `Exclusive` migration appended to the chain.
    NextLineExclusiveMigration,
    /// `same-line-online-migration`: the committed line, and one `Online`
    /// migration appended to the chain. A release that keeps the line.
    SameLineOnlineMigration,
}

/// How a variant sets the release line of the build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineStep {
    /// The committed line.
    Committed,
    /// The committed line + 1.
    Next,
}

/// The migration that a variant appends to the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppendedMigration {
    /// No migration: the chain is the embedded chain.
    None,
    /// One `Exclusive` migration: a table check validated under ACCESS
    /// EXCLUSIVE.
    Exclusive,
    /// One `Online` migration: the same check added `NOT VALID`.
    Online,
}

/// A value of `HORSIES_FAULT_HARNESS_BUILD` that names no variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct UnknownVariant;

impl FaultHarnessBuild {
    /// The variant that `value` names; `None` (the variable is unset) is
    /// [`FaultHarnessBuild::Committed`]. Pure; const, so the build reads it
    /// at compile time.
    ///
    /// Errors: [`UnknownVariant`] for any other text, the empty text
    /// included.
    pub(crate) const fn parse(value: Option<&str>) -> Result<Self, UnknownVariant> {
        match value {
            None => Ok(Self::Committed),
            Some(text) => {
                let bytes = text.as_bytes();
                if same_bytes(bytes, b"next-line") {
                    Ok(Self::NextLine)
                } else if same_bytes(bytes, b"next-line-exclusive-migration") {
                    Ok(Self::NextLineExclusiveMigration)
                } else if same_bytes(bytes, b"same-line-online-migration") {
                    Ok(Self::SameLineOnlineMigration)
                } else {
                    Err(UnknownVariant)
                }
            }
        }
    }

    /// How this variant sets the release line. Pure.
    pub(crate) const fn line_step(self) -> LineStep {
        match self {
            Self::Committed | Self::SameLineOnlineMigration => LineStep::Committed,
            Self::NextLine | Self::NextLineExclusiveMigration => LineStep::Next,
        }
    }

    /// The migration that this variant appends to the chain. Pure.
    pub(crate) const fn appended_migration(self) -> AppendedMigration {
        match self {
            Self::Committed | Self::NextLine => AppendedMigration::None,
            Self::NextLineExclusiveMigration => AppendedMigration::Exclusive,
            Self::SameLineOnlineMigration => AppendedMigration::Online,
        }
    }
}

/// Whether `left` and `right` hold the same bytes. Pure; const.
const fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// The variant of this build, read at compile time. An unknown value fails
/// the build.
pub(crate) const FAULT_HARNESS_BUILD: FaultHarnessBuild =
    match FaultHarnessBuild::parse(option_env!("HORSIES_FAULT_HARNESS_BUILD")) {
        Ok(variant) => variant,
        Err(UnknownVariant) => panic!(
            "HORSIES_FAULT_HARNESS_BUILD names no fault harness build variant; the values are \
             next-line, next-line-exclusive-migration and same-line-online-migration"
        ),
    };

// A variant is never a release-profile build: every published artifact is
// one, so no published build carries a variant.
const _: () = assert!(
    matches!(FAULT_HARNESS_BUILD, FaultHarnessBuild::Committed) || cfg!(debug_assertions),
    "HORSIES_FAULT_HARNESS_BUILD is set in a build without debug assertions; a fault harness \
     build variant is never a release build"
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unset_variable_is_the_committed_build() {
        assert_eq!(
            FaultHarnessBuild::parse(None),
            Ok(FaultHarnessBuild::Committed)
        );
    }

    #[test]
    fn each_variant_name_parses_to_its_variant() {
        assert_eq!(
            FaultHarnessBuild::parse(Some("next-line")),
            Ok(FaultHarnessBuild::NextLine),
        );
        assert_eq!(
            FaultHarnessBuild::parse(Some("next-line-exclusive-migration")),
            Ok(FaultHarnessBuild::NextLineExclusiveMigration),
        );
        assert_eq!(
            FaultHarnessBuild::parse(Some("same-line-online-migration")),
            Ok(FaultHarnessBuild::SameLineOnlineMigration),
        );
    }

    #[test]
    fn an_unknown_or_empty_value_is_refused() {
        assert_eq!(FaultHarnessBuild::parse(Some("")), Err(UnknownVariant));
        assert_eq!(FaultHarnessBuild::parse(Some("next")), Err(UnknownVariant));
        assert_eq!(
            FaultHarnessBuild::parse(Some("next-line ")),
            Err(UnknownVariant),
        );
    }

    #[test]
    fn each_variant_states_its_line_step_and_its_migration() {
        let facts = [
            (
                FaultHarnessBuild::Committed,
                LineStep::Committed,
                AppendedMigration::None,
            ),
            (
                FaultHarnessBuild::NextLine,
                LineStep::Next,
                AppendedMigration::None,
            ),
            (
                FaultHarnessBuild::NextLineExclusiveMigration,
                LineStep::Next,
                AppendedMigration::Exclusive,
            ),
            (
                FaultHarnessBuild::SameLineOnlineMigration,
                LineStep::Committed,
                AppendedMigration::Online,
            ),
        ];
        for (variant, step, migration) in facts {
            assert_eq!(variant.line_step(), step, "{variant:?}");
            assert_eq!(variant.appended_migration(), migration, "{variant:?}");
        }
    }

    /// The test build is the committed build: the suites never run with a
    /// variant.
    #[test]
    fn the_test_build_carries_no_variant() {
        assert_eq!(FAULT_HARNESS_BUILD, FaultHarnessBuild::Committed);
    }
}
