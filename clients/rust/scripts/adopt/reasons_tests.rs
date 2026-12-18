#[cfg(test)]
mod tests {
    use super::*;
    use crate::code_sets::{exact_code_sets, SendTransient, REASON_SET_USES};

    fn subject() -> ReasonSubject {
        ReasonSubject { call: CallName::Send, target: None }
    }

    #[test]
    fn every_reason_code_has_one_distinct_screaming_snake_text() {
        let mut seen = std::collections::HashSet::new();
        for code in ReasonCode::ALL {
            let text = code.text();
            assert!(text.chars().all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit()), "{text}");
            assert!(seen.insert(text), "two codes have the text {text}");
        }
    }

    #[test]
    fn every_code_of_the_core_text_matches_the_flat_code_text() {
        // A code that the core lists has the text of the flat code: no code is renamed between the two.
        for code in ReasonCode::ALL {
            if let Some(core) = crate::mirror::reason_code_to_core(*code) {
                assert_eq!(horsies_core::catalog::CodeEnum::wire_value(&core), code.text());
            }
        }
    }

    #[test]
    fn every_exact_code_set_lists_each_code_once_and_names_a_known_code() {
        let sets = exact_code_sets();
        assert!(sets.len() > 80);
        for (name, codes) in sets {
            assert!(!codes.is_empty(), "{name} is empty");
            let unique: std::collections::HashSet<_> = codes.iter().collect();
            assert_eq!(unique.len(), codes.len(), "{name} lists a code twice");
            for code in codes {
                assert!(ReasonCode::ALL.contains(&code), "{name}: {code:?}");
            }
        }
    }

    #[test]
    fn a_code_of_the_catalog_in_the_exact_set_narrows() {
        let narrowed = SendTransient::try_from(TransientCode::DatabaseUnreachable);
        assert_eq!(narrowed, Ok(SendTransient::DatabaseUnreachable));
    }

    #[test]
    fn a_code_of_the_catalog_outside_the_exact_set_is_refused_with_its_code_and_the_set() {
        let refused = SendTransient::try_from(TransientCode::AppDatabaseUnreachable);
        assert_eq!(
            refused,
            Err(CodeOutsideSet { code: ReasonCode::AppDatabaseUnreachable, set: "SendTransient" })
        );
    }

    #[test]
    fn an_exact_code_widens_to_the_catalog_and_to_the_flat_code_with_one_text() {
        let code = SendTransient::DatabaseConnectionLost;
        assert_eq!(TransientCode::from(code), TransientCode::DatabaseConnectionLost);
        assert_eq!(ReasonCode::from(code), ReasonCode::DatabaseConnectionLost);
        assert_eq!(code.to_string(), "DATABASE_CONNECTION_LOST");
        assert_eq!(TransientCode::DatabaseConnectionLost.text(), "DATABASE_CONNECTION_LOST");
    }

    #[test]
    fn a_coded_reason_gives_the_flat_code_of_its_exact_code() {
        let reason = TransientError { code: SendTransient::DatabaseUnreachable, subject: subject(), detail: "x".into() };
        assert_eq!(reason.code(), ReasonCode::DatabaseUnreachable);
        assert_eq!(reason.retry(), RetryCondition::Later);
        assert_eq!(reason.to_string(), "DATABASE_UNREACHABLE: x");
    }

    #[test]
    fn narrowing_a_reason_keeps_its_subject_and_detail_and_gives_a_refused_reason_back() {
        let wide = TransientError { code: TransientCode::DatabaseUnreachable, subject: subject(), detail: "d".into() };
        let narrow: TransientError<SendTransient> = wide.narrow().expect("in the set");
        assert_eq!(narrow.detail, "d");
        let outside = TransientError { code: TransientCode::AppDatabaseUnreachable, subject: subject(), detail: "e".into() };
        let back = outside.narrow::<SendTransient>().expect_err("outside the set");
        assert_eq!(back.detail, "e");
    }

    #[test]
    fn the_retry_text_is_the_stable_text_of_each_condition() {
        assert_eq!(RetryCondition::AfterCallerTransactionRestart.text(), "AFTER_CALLER_TRANSACTION_RESTART");
        assert_eq!(RetryCondition::Never.to_string(), "NEVER");
    }

    #[test]
    fn the_reason_set_registry_names_each_set_once_with_its_calls() {
        let mut names = std::collections::HashSet::new();
        for (name, uses) in REASON_SET_USES {
            assert!(names.insert(*name), "{name} twice");
            assert!(!uses.is_empty());
        }
        assert!(REASON_SET_USES.iter().any(|(name, uses)| *name == "SendReason" && uses.contains(&"app.send:NotSent")));
    }
}
