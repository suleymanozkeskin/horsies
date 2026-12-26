//! The path of a text before the one-pass writer: `serde_json` writes the value through an adapter that refuses a float that
//! is not finite, then the strict reader checks the whole text. It shares no writing code with the one-pass writer, so
//! the tests hold the two against each other.

use serde::ser::{
    self, Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant, Serializer,
};

use super::{number_token_field, token_form, CheckedNumber, TokenForm, NUMBER_TOKEN};
use crate::core::codec::json_text::JsonTextRefused;
use crate::core::codec::strict_read::{text_shape, TextShape};

/// The text of `value` and its shape, or the refusal.
pub(super) fn checked_text_of<T: Serialize + ?Sized>(
    value: &T,
) -> Result<(String, TextShape), JsonTextRefused> {
    let mut text = Vec::new();
    let mut writer = serde_json::Serializer::with_formatter(&mut text, PythonFloats);
    value
        .serialize(RejectNonFinite(&mut writer))
        .map_err(JsonTextRefused::NotJsonNative)?;
    let text = String::from_utf8(text).expect("serde_json writes UTF-8");
    let shape = text_shape(&text).map_err(JsonTextRefused::NotStrictJson)?;
    Ok((text, shape))
}

struct PythonFloats;

impl serde_json::ser::Formatter for PythonFloats {
    fn write_f32<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        value: f32,
    ) -> std::io::Result<()> {
        writer.write_all(python_float_text(&shortest_text(value)).as_bytes())
    }

    fn write_f64<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        value: f64,
    ) -> std::io::Result<()> {
        writer.write_all(python_float_text(&shortest_text(value)).as_bytes())
    }
}

/// The shortest `{:e}` text of a finite float, as Python picks its digits.
///
/// Where a float lies in the middle of two shortest texts, Rust's `{:e}` takes the upper one, and Python the one with the
/// even last digit. Rust rounds to a given number of digits as Python does, so that text is the answer when it reads back.
pub(super) fn shortest_text<F: std::fmt::LowerExp + std::str::FromStr + PartialEq + Copy>(
    value: F,
) -> String {
    let shortest = format!("{value:e}");
    let mantissa = shortest.split('e').next().unwrap_or_default();
    let digits = mantissa.bytes().filter(u8::is_ascii_digit).count();
    let nearest = format!("{value:.precision$e}", precision = digits - 1);
    match nearest.parse::<F>() {
        Ok(read) if read == value => nearest,
        Ok(_) | Err(_) => shortest,
    }
}

/// The decimal exponents that Python writes in fixed notation: `repr`
/// writes `d.ddd` times ten to an exponent from -4 to 15 without an
/// exponent (`Python/pystrtod.c`, `format_float_short`: `decpt` from -3 to
/// 16).
const PYTHON_FIXED_EXPONENTS: std::ops::RangeInclusive<i32> = -4..=15;

/// Python's `repr` text of a finite float, from Rust's `{:e}` text of the
/// same float (`-1.5e-7`, `1e16`, `0e0`).
///
/// Both give the shortest digits that read back to the float; they differ
/// only in notation. Python writes an exponent in
/// [`PYTHON_FIXED_EXPONENTS`] in fixed notation, with `.0` after an
/// integral value; any other exponent as `d.ddde±XX`, with a sign and at
/// least two exponent digits, and no `.` after a single digit. Pure.
pub(super) fn python_float_text(scientific: &str) -> String {
    let (negative, unsigned) = match scientific.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, scientific),
    };
    let (mantissa, exponent) = unsigned
        .split_once('e')
        .expect("Rust's `{:e}` text of a float has an exponent");
    let exponent: i32 = exponent
        .parse()
        .expect("Rust's `{:e}` text of a float has a decimal exponent");
    let digits: String = mantissa
        .chars()
        .filter(|&character| character != '.')
        .collect();
    let mut text = String::with_capacity(digits.len() + 8);
    if negative {
        text.push('-');
    }
    match PYTHON_FIXED_EXPONENTS.contains(&exponent) {
        true => push_fixed(&mut text, &digits, exponent),
        false => push_scientific(&mut text, &digits, exponent),
    }
    text
}

/// `digits` times ten to `exponent` (counted from the first digit) in fixed
/// notation, with at least one digit after the point.
fn push_fixed(text: &mut String, digits: &str, exponent: i32) {
    match usize::try_from(exponent) {
        Ok(power) => {
            let integer_digits = power + 1;
            match digits.len() <= integer_digits {
                true => {
                    text.push_str(digits);
                    text.extend(std::iter::repeat_n('0', integer_digits - digits.len()));
                    text.push_str(".0");
                }
                false => {
                    let (integer, fraction) = digits.split_at(integer_digits);
                    text.push_str(integer);
                    text.push('.');
                    text.push_str(fraction);
                }
            }
        }
        Err(_) => {
            // A negative exponent here is -4 to -1: 3 to 0 zeros after the point.
            let leading_zeros =
                usize::try_from(exponent.unsigned_abs() - 1).expect("a u32 fits a usize");
            text.push_str("0.");
            text.extend(std::iter::repeat_n('0', leading_zeros));
            text.push_str(digits);
        }
    }
}

/// `digits` times ten to `exponent` as `d.ddde±XX`.
fn push_scientific(text: &mut String, digits: &str, exponent: i32) {
    let (first, rest) = digits.split_at(1);
    text.push_str(first);
    if !rest.is_empty() {
        text.push('.');
        text.push_str(rest);
    }
    let sign = match exponent < 0 {
        true => '-',
        false => '+',
    };
    text.push_str(&format!("e{sign}{:02}", exponent.unsigned_abs()));
}

fn non_finite_error<E: ser::Error>(kind: &str, repr: &str) -> E {
    E::custom(format!(
        "non-finite {kind} float ({repr}) is not valid JSON; RFC 8259 forbids NaN and Infinity",
    ))
}

/// A transparent serializer that rejects non-finite floats and forwards
/// everything else to `S`.
struct RejectNonFinite<S>(S);

/// Wraps a value so it is (re)serialized through [`RejectNonFinite`].
struct Wrap<'a, T: ?Sized>(&'a T);

impl<T: ?Sized + Serialize> Serialize for Wrap<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(RejectNonFinite(serializer))
    }
}

impl<S: Serializer> Serializer for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = RejectNonFinite<S::SerializeSeq>;
    type SerializeTuple = RejectNonFinite<S::SerializeTuple>;
    type SerializeTupleStruct = RejectNonFinite<S::SerializeTupleStruct>;
    type SerializeTupleVariant = RejectNonFinite<S::SerializeTupleVariant>;
    type SerializeMap = RejectNonFinite<S::SerializeMap>;
    type SerializeStruct = RejectNonFiniteStruct<S>;
    type SerializeStructVariant = RejectNonFinite<S::SerializeStructVariant>;

    fn serialize_f32(self, v: f32) -> Result<Self::Ok, Self::Error> {
        if v.is_finite() {
            self.0.serialize_f32(v)
        } else {
            Err(non_finite_error("f32", &v.to_string()))
        }
    }

    fn serialize_f64(self, v: f64) -> Result<Self::Ok, Self::Error> {
        if v.is_finite() {
            self.0.serialize_f64(v)
        } else {
            Err(non_finite_error("f64", &v.to_string()))
        }
    }

    fn serialize_bool(self, v: bool) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_bool(v)
    }
    fn serialize_i8(self, v: i8) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_i8(v)
    }
    fn serialize_i16(self, v: i16) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_i16(v)
    }
    fn serialize_i32(self, v: i32) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_i32(v)
    }
    fn serialize_i64(self, v: i64) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_i64(v)
    }
    fn serialize_i128(self, v: i128) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_i128(v)
    }
    fn serialize_u8(self, v: u8) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_u8(v)
    }
    fn serialize_u16(self, v: u16) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_u16(v)
    }
    fn serialize_u32(self, v: u32) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_u32(v)
    }
    fn serialize_u64(self, v: u64) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_u64(v)
    }
    fn serialize_u128(self, v: u128) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_u128(v)
    }
    fn serialize_char(self, v: char) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_char(v)
    }
    fn serialize_str(self, v: &str) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_str(v)
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_bytes(v)
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_none()
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_some(&Wrap(value))
    }

    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_unit()
    }
    fn serialize_unit_struct(self, name: &'static str) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_unit_struct(name)
    }
    fn serialize_unit_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_unit_variant(name, variant_index, variant)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_newtype_struct(name, &Wrap(value))
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        // The variant writes `{"Name": value}`: one object around the value.
        self.0
            .serialize_newtype_variant(name, variant_index, variant, &Wrap(value))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        Ok(RejectNonFinite(self.0.serialize_seq(len)?))
    }
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        Ok(RejectNonFinite(self.0.serialize_tuple(len)?))
    }
    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        Ok(RejectNonFinite(self.0.serialize_tuple_struct(name, len)?))
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        // The variant writes `{"Name": [...]}`: an object, then an array.
        Ok(RejectNonFinite(self.0.serialize_tuple_variant(
            name,
            variant_index,
            variant,
            len,
        )?))
    }
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Ok(RejectNonFinite(self.0.serialize_map(len)?))
    }
    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        match (name == NUMBER_TOKEN, token_form()) {
            // `serde_json::Number` under `arbitrary_precision`: serde_json
            // writes the text of one number, not an object. It opens no
            // level; the field is checked and written by
            // `RejectNonFiniteStruct`.
            (true, TokenForm::Number) => Ok(RejectNonFiniteStruct::NumberToken {
                serializer: Some(self.0),
                written: None,
            }),
            // An ordinary struct: serde_json writes an object, one level.
            (true, TokenForm::Object) | (false, TokenForm::Number | TokenForm::Object) => {
                Ok(RejectNonFiniteStruct::Fields {
                    inner: self.0.serialize_struct(name, len)?,
                })
            }
        }
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        // The variant writes `{"Name": {...}}`: two objects.
        Ok(RejectNonFinite(self.0.serialize_struct_variant(
            name,
            variant_index,
            variant,
            len,
        )?))
    }

    fn collect_str<T: ?Sized + std::fmt::Display>(
        self,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.0.collect_str(value)
    }

    fn is_human_readable(&self) -> bool {
        self.0.is_human_readable()
    }
}

impl<S: SerializeSeq> SerializeSeq for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_element(&Wrap(value))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeTuple> SerializeTuple for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_element(&Wrap(value))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeTupleStruct> SerializeTupleStruct for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_field(&Wrap(value))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeTupleVariant> SerializeTupleVariant for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_field(&Wrap(value))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeMap> SerializeMap for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        self.0.serialize_key(&Wrap(key))
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_value(&Wrap(value))
    }
    fn serialize_entry<K: ?Sized + Serialize, V: ?Sized + Serialize>(
        &mut self,
        key: &K,
        value: &V,
    ) -> Result<(), Self::Error> {
        self.0.serialize_entry(&Wrap(key), &Wrap(value))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

/// The sub-serializer of a struct under [`RejectNonFinite`].
enum RejectNonFiniteStruct<S: Serializer> {
    /// Named fields: an object, one level.
    Fields { inner: S::SerializeStruct },
    /// The text of one number, in the field [`NUMBER_TOKEN`]. The serializer
    /// is held until the field arrives: a float is written as a float, so
    /// that its bytes do not depend on whether `serde_json` writes a number
    /// as its text.
    NumberToken {
        serializer: Option<S>,
        written: Option<S::Ok>,
    },
}

impl<S: Serializer> SerializeStruct for RejectNonFiniteStruct<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        match self {
            Self::Fields { inner } => inner.serialize_field(key, &Wrap(value)),
            Self::NumberToken {
                serializer,
                written,
            } => {
                let number = number_token_field(key, value).map_err(ser::Error::custom)?;
                let Some(serializer) = serializer.take() else {
                    return Err(ser::Error::custom("a number token holds one field"));
                };
                *written = Some(write_number_token(serializer, number, key, value)?);
                Ok(())
            }
        }
    }
    fn skip_field(&mut self, key: &'static str) -> Result<(), Self::Error> {
        match self {
            Self::Fields { inner } => inner.skip_field(key),
            Self::NumberToken { .. } => Ok(()),
        }
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        match self {
            Self::Fields { inner } => inner.end(),
            Self::NumberToken { written, .. } => written.ok_or_else(|| {
                ser::Error::custom("a number token holds the field it is named for")
            }),
        }
    }
}

/// Write the number of a checked token. A float goes through `serialize_f64`,
/// the writer of every other float. An integer that 64 bits hold goes through
/// `serialize_i64` or `serialize_u64` (so `-0` is `0`, as in every client). A
/// longer integer keeps its digits: the token goes on to the serializer,
/// which writes the text of a number that it holds as text and an exact
/// integer of any length.
fn write_number_token<S: Serializer, T: ?Sized + Serialize>(
    serializer: S,
    number: CheckedNumber,
    key: &'static str,
    value: &T,
) -> Result<S::Ok, S::Error> {
    match number {
        CheckedNumber::Float(float) => serializer.serialize_f64(float),
        CheckedNumber::Signed(signed) => serializer.serialize_i64(signed),
        CheckedNumber::Unsigned(unsigned) => serializer.serialize_u64(unsigned),
        CheckedNumber::Digits => {
            let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
            token.serialize_field(key, value)?;
            token.end()
        }
    }
}

impl<S: SerializeStructVariant> SerializeStructVariant for RejectNonFinite<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.0.serialize_field(key, &Wrap(value))
    }
    fn skip_field(&mut self, key: &'static str) -> Result<(), Self::Error> {
        self.0.skip_field(key)
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}
