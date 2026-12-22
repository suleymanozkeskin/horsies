//! The members of a JSON object text, each value as its text.

use super::strict_read::{stored_array_item_ranges, stored_object_member_ranges, StrictJsonError};

/// The members of the JSON object `text`, each value as its text, in text
/// order. The callers pass a text that the strict read rule took, or the
/// text of a member of one, so no key repeats. A member value is not
/// parsed: an integer outside the `i64` and `u64` range keeps its digits.
///
/// The strict reader finds the member text; no second JSON parser reads the
/// text, so every text that the strict read rule accepts is an object whose
/// members read here.
///
/// Errors: the refusal of the strict read rule for a text that is not one
/// strict JSON object. Pure.
pub fn object_members(text: &str) -> Result<Vec<(String, &str)>, StrictJsonError> {
    let members = stored_object_member_ranges(text)?;
    Ok(members
        .into_iter()
        .map(|(key, range)| (key, &text[range]))
        .collect())
}

/// The items of the JSON array `text`, each as its text, in text order.
///
/// Errors: the refusal of the strict read rule for a text that is not one
/// strict JSON array. Pure.
pub(crate) fn array_items(text: &str) -> Result<Vec<&str>, StrictJsonError> {
    let items = stored_array_item_ranges(text)?;
    Ok(items.into_iter().map(|range| &text[range]).collect())
}

#[cfg(test)]
mod tests {
    use super::object_members;

    #[test]
    fn each_member_keeps_its_text_in_text_order() {
        let text =
            r#"{"b": 340282366920938463463374607431768211455, "a": [1e-05, -9223372036854775809]}"#;
        let members: Vec<(String, &str)> = object_members(text).unwrap();
        assert_eq!(
            members,
            vec![
                ("b".to_owned(), "340282366920938463463374607431768211455"),
                ("a".to_owned(), "[1e-05, -9223372036854775809]"),
            ]
        );
    }

    #[test]
    fn a_text_that_is_not_one_object_is_refused() {
        for text in ["[1]", "1", r#"{"a":1} {}"#] {
            assert!(object_members(text).is_err(), "{text}");
        }
    }

    #[test]
    fn an_object_key_that_names_serde_json_raw_value_stays_a_member() {
        let text = r#"{"$serde_json::private::RawValue":"RUN_EXPIRED","other":1}"#;
        let members = object_members(text).unwrap();
        assert_eq!(
            members,
            vec![
                (
                    "$serde_json::private::RawValue".to_owned(),
                    r#""RUN_EXPIRED""#
                ),
                ("other".to_owned(), "1"),
            ]
        );
    }
}
