//! The refusal of a stored code that names no variant of its declaration type.

/// A registry column holds a code outside its closed set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the registry column `{column}` holds the unknown code {code}")]
pub struct UnknownStoredCode {
    pub column: &'static str,
    pub code: i16,
}

#[cfg(test)]
mod tests {
    use super::super::{RetentionFamily, RunLimitScope, RunLimitWhenFull, TaskKind, WorkflowForm};
    use super::UnknownStoredCode;

    #[test]
    fn each_declaration_type_names_its_column_for_an_unknown_code() {
        for code in [0_i16, 4] {
            for (read, column) in [
                (TaskKind::from_i16(code).map(drop), "task kind"),
                (WorkflowForm::from_i16(code).map(drop), "workflow form"),
                (RunLimitScope::from_i16(code).map(drop), "run_limit_scope"),
                (RunLimitWhenFull::from_i16(code).map(drop), "when_full"),
                (
                    RetentionFamily::from_i16(code).map(drop),
                    "retention family",
                ),
            ] {
                assert_eq!(read, Err(UnknownStoredCode { column, code }));
            }
        }
    }
}
