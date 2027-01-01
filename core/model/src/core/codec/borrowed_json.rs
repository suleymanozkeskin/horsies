//! A strict JSON text as a tree that borrows from the text.
//!
//! For a reader that looks at each value one time and then drops the tree, as
//! the reader of the metadata of a frame. One pass applies the strict read rule
//! ([`super::strict_read`]) and makes the tree, and a text or a name without an
//! escape is a part of the text that was read.

use std::borrow::Cow;
use std::collections::HashSet;

use super::strict_read::{JsonKind, KeySpan, NumKind, StrictJsonError, StrictScanner};

/// One value of a JSON text.
#[derive(Debug, Clone, PartialEq)]
pub enum BorrowedJson<'text> {
    Null,
    Bool(bool),
    Number(BorrowedNumber),
    Text(Cow<'text, str>),
    Array(Vec<BorrowedJson<'text>>),
    Object(BorrowedObject<'text>),
}

/// The value of a number, as far as 64 bits hold it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BorrowedNumber {
    /// A whole number from 0 on.
    Whole(u64),
    /// A whole number below 0.
    Negative(i64),
    /// A whole number that has no place in 64 bits.
    WiderThan64Bits,
    /// A number with a fraction or an exponent, or `-0`, whose sign no integer holds.
    Float(f64),
}

/// The members of a JSON object, in the order of its text. No name occurs twice.
#[derive(Debug, Clone, PartialEq)]
pub struct BorrowedObject<'text> {
    members: Vec<(Cow<'text, str>, BorrowedJson<'text>)>,
}

impl<'text> BorrowedObject<'text> {
    /// The value of the member `name`, or `None` when the object has no such
    /// member. It looks at the members one after the other: the objects of a
    /// frame have at most some 20. Pure.
    pub fn get(&self, name: &str) -> Option<&BorrowedJson<'text>> {
        self.members
            .iter()
            .find_map(|(member, value)| (member == name).then_some(value))
    }

    /// The names of the members. Pure.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.members.iter().map(|(name, _value)| name.as_ref())
    }
}

/// The members for which an object has room at first: as many as most objects of
/// a frame have at most. Engine tuning: the list grows when there are more.
const ROOM_AT_FIRST: usize = 8;

/// The members among which a name that occurs twice is found by a look at each
/// name. A larger object gets a set of its names, so the time of the read stays
/// in line with the length of the text. Engine tuning: the answer is the same
/// with each value.
const NAMES_LOOKED_AT: usize = 32;

/// Read `payload` as one JSON text with at most `levels` arrays and objects
/// inside each other.
///
/// Errors: the refusal of [`super::check_json_bytes`] for the same bytes, and
/// [`StrictJsonError::TooDeep`] with `levels` in place of its limit. Pure. It
/// calls itself for each level, so `levels` also bounds the call stack.
pub fn read_borrowed_json(
    payload: &[u8],
    levels: usize,
) -> Result<BorrowedJson<'_>, StrictJsonError> {
    if payload.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    let text = std::str::from_utf8(payload).map_err(|error| StrictJsonError::NotUtf8 {
        offset: error.valid_up_to(),
    })?;
    let mut reader = TreeReader {
        text,
        scanner: StrictScanner::new(text.as_bytes()),
        unescaped: Vec::new(),
        levels,
    };
    let value = reader.value(0)?;
    reader.scanner.expect_eof()?;
    Ok(value)
}

/// What [`read_borrowed_json`] keeps while it reads one text.
struct TreeReader<'text> {
    text: &'text str,
    scanner: StrictScanner<'text>,
    /// The room in which a text loses its escapes.
    unescaped: Vec<u8>,
    levels: usize,
}

/// The names of an open object, for the rule that none occurs twice.
enum NamesBefore {
    /// At most [`NAMES_LOOKED_AT`]: the members hold them.
    InTheMembers,
    InASet(HashSet<String>),
}

impl NamesBefore {
    /// Takes the name of the member that comes after `members`. `false`: the
    /// object has it already.
    fn take(&mut self, name: &str, members: &[(Cow<'_, str>, BorrowedJson<'_>)]) -> bool {
        let mut before = members.iter().map(|(before, _value)| before.as_ref());
        match self {
            Self::InTheMembers if members.len() < NAMES_LOOKED_AT => {
                before.all(|before| before != name)
            }
            Self::InTheMembers => {
                let mut names: HashSet<String> = before.map(str::to_owned).collect();
                let is_new = names.insert(name.to_owned());
                *self = Self::InASet(names);
                is_new
            }
            Self::InASet(names) => names.insert(name.to_owned()),
        }
    }
}

impl<'text> TreeReader<'text> {
    /// The value at the scanner, which stands inside `around` arrays and
    /// objects.
    fn value(&mut self, around: usize) -> Result<BorrowedJson<'text>, StrictJsonError> {
        Ok(match self.scanner.peek_kind()? {
            JsonKind::Null => {
                self.scanner.scan_null()?;
                BorrowedJson::Null
            }
            JsonKind::Bool => BorrowedJson::Bool(self.scanner.scan_bool()?),
            JsonKind::Number => BorrowedJson::Number(self.number()?),
            JsonKind::String => BorrowedJson::Text(self.text()?),
            JsonKind::Array => BorrowedJson::Array(self.array(around)?),
            JsonKind::Object => BorrowedJson::Object(self.object(around)?),
        })
    }

    fn number(&mut self) -> Result<BorrowedNumber, StrictJsonError> {
        let number = self.scanner.scan_number()?;
        Ok(match number.kind {
            NumKind::U64(value) => BorrowedNumber::Whole(value),
            NumKind::I64(0) if number.lexeme.starts_with('-') => BorrowedNumber::Float(-0.0),
            NumKind::I64(value) => {
                u64::try_from(value).map_or(BorrowedNumber::Negative(value), BorrowedNumber::Whole)
            }
            NumKind::BigInt(_digits) => BorrowedNumber::WiderThan64Bits,
            NumKind::Float(value) => BorrowedNumber::Float(value),
        })
    }

    /// The name or the text at the scanner. Only one with an escape is copied.
    fn text(&mut self) -> Result<Cow<'text, str>, StrictJsonError> {
        self.unescaped.clear();
        Ok(match self.scanner.scan_key_span(&mut self.unescaped)? {
            KeySpan::Input { start, len } => Cow::Borrowed(&self.text[start..start + len]),
            KeySpan::Arena { .. } => {
                Cow::Owned(String::from_utf8_lossy(&self.unescaped).into_owned())
            }
        })
    }

    /// Move past the bracket `open` of an array or object inside `around`
    /// others. Gives the new depth.
    fn open(&mut self, open: u8, around: usize) -> Result<usize, StrictJsonError> {
        if around == self.levels {
            return Err(StrictJsonError::TooDeep { limit: self.levels });
        }
        match self.scanner.consume_byte(open) {
            true => Ok(around + 1),
            false => Err(self.scanner.unexpected()),
        }
    }

    fn array(&mut self, around: usize) -> Result<Vec<BorrowedJson<'text>>, StrictJsonError> {
        let depth = self.open(b'[', around)?;
        let mut items = Vec::new();
        if self.scanner.consume_byte(b']') {
            return Ok(items);
        }
        loop {
            items.push(self.value(depth)?);
            if self.scanner.consume_byte(b']') {
                return Ok(items);
            }
            if !self.scanner.consume_byte(b',') {
                return Err(self.scanner.unexpected());
            }
        }
    }

    fn object(&mut self, around: usize) -> Result<BorrowedObject<'text>, StrictJsonError> {
        let depth = self.open(b'{', around)?;
        if self.scanner.consume_byte(b'}') {
            return Ok(BorrowedObject {
                members: Vec::new(),
            });
        }
        let mut members = Vec::with_capacity(ROOM_AT_FIRST);
        let mut before = NamesBefore::InTheMembers;
        loop {
            self.scanner.skip_ws();
            let offset = self.scanner.pos();
            let name = self.text()?;
            if !before.take(&name, &members) {
                return Err(StrictJsonError::DuplicateKey { offset });
            }
            if !self.scanner.consume_byte(b':') {
                return Err(self.scanner.unexpected());
            }
            members.push((name, self.value(depth)?));
            if self.scanner.consume_byte(b'}') {
                return Ok(BorrowedObject { members });
            }
            if !self.scanner.consume_byte(b',') {
                return Err(self.scanner.unexpected());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::codec::{check_json_bytes, SyntaxReason, MAX_JSON_DEPTH};

    fn read(text: &str) -> BorrowedJson<'_> {
        read_borrowed_json(text.as_bytes(), MAX_JSON_DEPTH).expect("the text is strict JSON")
    }

    /// The tree of `serde_json` for the same text, as a tree of this module.
    fn of_serde_json(value: &serde_json::Value) -> BorrowedJson<'_> {
        match value {
            serde_json::Value::Null => BorrowedJson::Null,
            serde_json::Value::Bool(flag) => BorrowedJson::Bool(*flag),
            serde_json::Value::Number(number) => {
                BorrowedJson::Number(match (number.as_u64(), number.as_i64()) {
                    (Some(whole), _) => BorrowedNumber::Whole(whole),
                    // `-0`: with `arbitrary-precision` the number keeps its text, and that text reads as the integer 0.
                    (None, Some(0)) => BorrowedNumber::Float(-0.0),
                    (None, Some(whole)) => BorrowedNumber::Negative(whole),
                    (None, None) => {
                        BorrowedNumber::Float(number.as_f64().expect("a float of binary64"))
                    }
                })
            }
            serde_json::Value::String(text) => BorrowedJson::Text(Cow::Borrowed(text)),
            serde_json::Value::Array(items) => {
                BorrowedJson::Array(items.iter().map(of_serde_json).collect())
            }
            serde_json::Value::Object(members) => BorrowedJson::Object(BorrowedObject {
                members: members
                    .iter()
                    .map(|(name, value)| (Cow::Borrowed(name.as_str()), of_serde_json(value)))
                    .collect(),
            }),
        }
    }

    const SAMPLE: &str = r#" { "kind" : "run", "whole": 7, "below": -12, "signs": [0, -0], "part": 1.5e3, "none": null,
        "flags": [true, false], "inner": {"a\u0062c": "x\ny", "empty": {}, "list": []}, "u": "\uD83D\uDE00 é" } "#;

    #[test]
    fn the_tree_has_the_values_and_the_order_of_the_text() {
        let value: serde_json::Value = serde_json::from_str(SAMPLE).unwrap();
        assert_eq!(read(SAMPLE), of_serde_json(&value));
        let BorrowedJson::Object(object) = read(SAMPLE) else {
            panic!("the sample is an object")
        };
        assert_eq!(
            object.names().collect::<Vec<_>>(),
            ["kind", "whole", "below", "signs", "part", "none", "flags", "inner", "u"],
        );
        assert_eq!(
            object.get("below"),
            Some(&BorrowedJson::Number(BorrowedNumber::Negative(-12))),
        );
        assert_eq!(object.get("Kind"), None);
    }

    #[test]
    fn a_text_without_an_escape_is_a_part_of_the_text_that_was_read() {
        let text = r#"{"plain":"value","with\tescape":"a\"b"}"#;
        let BorrowedJson::Object(object) = read(text) else {
            panic!("the text is an object")
        };
        let owned = |text: &Cow<'_, str>| matches!(text, Cow::Owned(_));
        let found: Vec<_> = object
            .members
            .iter()
            .map(|(name, value)| match value {
                BorrowedJson::Text(text) => {
                    (name.as_ref(), owned(name), text.as_ref(), owned(text))
                }
                other => panic!("{other:?} is no text"),
            })
            .collect();
        assert_eq!(
            found,
            [
                ("plain", false, "value", false),
                ("with\tescape", true, "a\"b", true),
            ],
        );
    }

    #[test]
    fn a_number_is_whole_negative_wide_or_a_float() {
        for (text, number) in [
            ("0", BorrowedNumber::Whole(0)),
            ("18446744073709551615", BorrowedNumber::Whole(u64::MAX)),
            ("18446744073709551616", BorrowedNumber::WiderThan64Bits),
            ("-1", BorrowedNumber::Negative(-1)),
            ("-0", BorrowedNumber::Float(-0.0)),
            ("-9223372036854775808", BorrowedNumber::Negative(i64::MIN)),
            ("-9223372036854775809", BorrowedNumber::WiderThan64Bits),
            ("1.0", BorrowedNumber::Float(1.0)),
            ("1e2", BorrowedNumber::Float(100.0)),
        ] {
            assert_eq!(read(text), BorrowedJson::Number(number), "{text}");
        }
    }

    /// Each text that differs from the sample in one byte, each start of it, and a list of faults.
    #[test]
    fn a_text_is_refused_as_the_strict_check_refuses_it() {
        let sample = SAMPLE.as_bytes();
        let mut texts: Vec<Vec<u8>> = (0..sample.len())
            .map(|end| sample[..end].to_vec())
            .collect();
        for place in 0..sample.len() {
            for byte in *b"\"\\{}[]:,0-.eE truNn\n\x01\xff" {
                let mut changed = sample.to_vec();
                changed[place] = byte;
                texts.push(changed);
            }
        }
        for fault in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"\u0061":2}"#,
            r#"{"a":{"b":1},"a":{"b":1}}"#,
            r#"{"a":1,}"#,
            "[1,]",
            "[1 2]",
            "{} {}",
            "NaN",
            "[-Infinity]",
            "1e999",
            r#""\ud800""#,
        ] {
            texts.push(fault.as_bytes().to_vec());
        }
        // The first and the last name again, in objects around the size that gets a set of names.
        for count in NAMES_LOOKED_AT - 2..=NAMES_LOOKED_AT + 2 {
            let members: Vec<String> = (0..count)
                .map(|name| format!(r#""name {name}":{name}"#))
                .collect();
            let members = members.join(",");
            texts.push(format!("{{{members}}}").into_bytes());
            for name in [0, count - 1] {
                texts.push(format!(r#"{{{members},"name {name}":0}}"#).into_bytes());
                texts.push(format!(r#"{{{members},"more":0,"name {name}":0}}"#).into_bytes());
            }
        }
        let mut refused = 0;
        for text in &texts {
            let read = read_borrowed_json(text, MAX_JSON_DEPTH).map(|_tree| ());
            refused += usize::from(read.is_err());
            assert_eq!(
                read,
                check_json_bytes(text),
                "{}",
                String::from_utf8_lossy(text)
            );
        }
        assert!(
            refused > texts.len() / 2,
            "only {refused} of {} are broken",
            texts.len()
        );
    }

    #[test]
    fn the_caller_gives_the_levels() {
        assert!(read_borrowed_json(b"[[1]]", 2).is_ok());
        assert_eq!(
            read_borrowed_json(br#"[{"a":[1]}]"#, 2),
            Err(StrictJsonError::TooDeep { limit: 2 }),
        );
        assert_eq!(read_borrowed_json(b"", 2), Err(StrictJsonError::Empty),);
        assert_eq!(
            read_borrowed_json(b"[1", 2),
            Err(StrictJsonError::Syntax {
                offset: 2,
                reason: SyntaxReason::UnexpectedEnd,
            }),
        );
    }
}
