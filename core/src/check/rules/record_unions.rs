//! The static rule about the record unions of the declared types: two members that a decoder cannot tell apart.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use super::found::Found;
use crate::check::{CheckProblemCode, RecordMemberShape, RecordUnionDeclaration};

/// The fields that one member accepts.
fn fields_of(member: &RecordMemberShape) -> HashSet<&str> {
    member.fields.iter().map(String::as_str).collect()
}

/// The fields that one member requires.
fn required_of(member: &RecordMemberShape) -> HashSet<&str> {
    member.required.iter().map(String::as_str).collect()
}

/// Whether two literal value sets share no value.
fn disjoint(left: &[String], right: &[String]) -> bool {
    if left.is_empty() || right.is_empty() {
        return false;
    }
    let left_values: HashSet<&str> = left.iter().map(String::as_str).collect();
    right
        .iter()
        .all(|value| !left_values.contains(value.as_str()))
}

/// Whether a required literal field tells the two members apart: both members accept the field, at least one
/// requires it, both constrain it to a literal, and their literal value sets share no value. Pure.
fn literal_field_distinguishes(
    left: &RecordMemberShape,
    right: &RecordMemberShape,
    left_required: &HashSet<&str>,
    right_required: &HashSet<&str>,
) -> bool {
    let left_fields = fields_of(left);
    let right_fields = fields_of(right);
    for left_literal in &left.literals {
        if !left_fields.contains(left_literal.name.as_str())
            || !right_fields.contains(left_literal.name.as_str())
        {
            continue;
        }
        let Some(right_literal) = right
            .literals
            .iter()
            .find(|literal| literal.name == left_literal.name)
        else {
            continue;
        };
        let required_somewhere = left_required.contains(left_literal.name.as_str())
            || right_required.contains(left_literal.name.as_str());
        if required_somewhere && disjoint(&left_literal.values, &right_literal.values) {
            return true;
        }
    }
    false
}

/// Whether one JSON object can fit both record members and the decoder must choose the first: every required
/// field of each member is accepted by the other, and no required literal field tells the members apart. Pure.
fn members_overlap(left: &RecordMemberShape, right: &RecordMemberShape) -> bool {
    let left_fields = fields_of(left);
    let right_fields = fields_of(right);
    if !left
        .required
        .iter()
        .all(|field| right_fields.contains(field.as_str()))
        || !right
            .required
            .iter()
            .all(|field| left_fields.contains(field.as_str()))
    {
        return false;
    }
    let left_required = required_of(left);
    let right_required = required_of(right);
    !literal_field_distinguishes(left, right, &left_required, &right_required)
}

/// Adds `RECORD_UNION_MEMBERS_OVERLAP` for each pair of members of a record union that a decoder cannot tell
/// apart, in declaration order.
pub(crate) fn record_union_problems(unions: &[RecordUnionDeclaration], found: &mut Found) {
    for union in unions {
        for (index, left) in union.members.iter().enumerate() {
            for right in union.members.iter().skip(index + 1) {
                if !members_overlap(left, right) {
                    continue;
                }
                found.add(
                    CheckProblemCode::RecordUnionMembersOverlap,
                    &union.subject,
                    &format!(
                        "record union {} has members `{}` and `{}` that a decoder cannot tell apart: one object fits both and the decoder takes the first member; give the members a required literal field with different values, or make their required fields differ",
                        union.location, left.name, right.name
                    ),
                    union.site.location(),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::check::RecordLiteralField;

    fn member(name: &str, fields: &[&str], required: &[&str]) -> RecordMemberShape {
        RecordMemberShape {
            name: name.to_owned(),
            fields: fields.iter().map(|field| (*field).to_owned()).collect(),
            required: required.iter().map(|field| (*field).to_owned()).collect(),
            literals: Vec::new(),
        }
    }

    fn with_literal(
        mut member: RecordMemberShape,
        field: &str,
        values: &[&str],
    ) -> RecordMemberShape {
        member.literals.push(RecordLiteralField {
            name: field.to_owned(),
            values: values.iter().map(|value| (*value).to_owned()).collect(),
        });
        member
    }

    fn union(members: Vec<RecordMemberShape>) -> RecordUnionDeclaration {
        RecordUnionDeclaration {
            subject: "task t".to_owned(),
            location: "input".to_owned(),
            members,
            site: crate::check::DefinitionSite::NotCaptured,
        }
    }

    fn problems(unions: &[RecordUnionDeclaration]) -> Vec<crate::check::CheckProblem> {
        let mut found = Found::none();
        record_union_problems(unions, &mut found);
        found.into_problems()
    }

    #[test]
    fn two_members_with_one_accepted_object_are_refused() {
        let found = problems(&[union(vec![
            member("Left", &["a", "b"], &["a"]),
            member("Right", &["a", "b"], &["a"]),
        ])]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].code, CheckProblemCode::RecordUnionMembersOverlap);
        assert_eq!(found[0].subject.as_str(), "task t");
        assert!(found[0].detail.as_str().contains("input"));
        assert!(found[0].detail.as_str().contains("Left"));
        assert!(found[0].detail.as_str().contains("Right"));
    }

    #[test]
    fn required_fields_that_fit_both_members_overlap_when_the_other_fields_are_optional() {
        let found = problems(&[union(vec![
            member("Left", &["a"], &["a"]),
            member("Right", &["a", "b"], &["a"]),
        ])]);
        assert_eq!(found.len(), 1);
    }

    #[test]
    fn a_required_field_that_the_other_member_does_not_accept_keeps_them_apart() {
        assert!(problems(&[union(vec![
            member("WorkOut", &["path"], &["path"]),
            member("RunSummary", &["path", "entries"], &["path", "entries"]),
        ])])
        .is_empty());
    }

    #[test]
    fn a_required_literal_field_with_disjoint_values_keeps_them_apart() {
        let found = problems(&[union(vec![
            with_literal(
                member("A", &["kind", "x"], &["kind", "x"]),
                "kind",
                &["s:a"],
            ),
            with_literal(
                member("B", &["kind", "x"], &["kind", "x"]),
                "kind",
                &["s:b"],
            ),
        ])]);
        assert!(found.is_empty(), "{found:?}");
    }

    #[test]
    fn a_literal_field_required_by_one_member_and_optional_in_the_other_keeps_them_apart() {
        let found = problems(&[union(vec![
            with_literal(
                member("A", &["kind", "x"], &["kind", "x"]),
                "kind",
                &["s:a"],
            ),
            with_literal(member("B", &["kind", "x"], &["x"]), "kind", &["s:b"]),
        ])]);
        assert!(found.is_empty(), "{found:?}");
    }

    #[test]
    fn a_literal_field_optional_in_both_members_does_not_keep_them_apart() {
        let found = problems(&[union(vec![
            with_literal(member("A", &["kind", "x"], &["x"]), "kind", &["s:a"]),
            with_literal(member("B", &["kind", "x"], &["x"]), "kind", &["s:b"]),
        ])]);
        assert_eq!(found.len(), 1);
    }

    #[test]
    fn literal_value_sets_that_share_a_value_overlap() {
        let found = problems(&[union(vec![
            with_literal(member("A", &["kind"], &["kind"]), "kind", &["s:a", "s:b"]),
            with_literal(member("B", &["kind"], &["kind"]), "kind", &["s:b"]),
        ])]);
        assert_eq!(found.len(), 1);
    }
}
