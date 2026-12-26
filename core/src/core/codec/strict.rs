//! Strict JSON serialization that rejects non-finite floats (NaN, ±Infinity) at
//! any depth.
//!
//! Plain `serde_json` silently encodes a non-finite `f32`/`f64` as JSON `null`,
//! which either corrupts the value or turns an `Option<f64>` into `None` on the
//! far side. These helpers fail closed instead, so a non-finite value is
//! rejected at the producer boundary rather than persisted. This mirrors
//! Python's producer-side fence (`json.dumps(allow_nan=False)` plus
//! `_validate_json_native`, PR #84).
//!
//! [`RejectNonFinite`] is a transparent [`Serializer`] adapter: it forwards
//! every operation to the wrapped serializer except `serialize_f32`/
//! `serialize_f64`, which error on a non-finite value. The same newtype wraps
//! each compound sub-serializer, and every nested value is re-wrapped via
//! [`Wrap`], so the check applies at any depth.

use std::cell::RefCell;
use std::io::Write;
use std::sync::OnceLock;

use serde::ser::{
    self, Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant, Serializer,
};

use super::strict_read::{check_number_token, NumberKind, NumberTokenRefused};
use super::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};

/// Serialize `value` to JSON bytes, rejecting any non-finite float.
///
/// The text is `serde_json::to_vec`'s compact text, with each float written
/// as Python's `json.dumps` writes it ([`PythonFloats`]).
pub fn to_json_bytes_strict<T: Serialize + ?Sized>(
    value: &T,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut buf = Vec::with_capacity(128);
    to_json_writer_strict(value, &mut buf)?;
    Ok(buf)
}

/// Write `value` as JSON to `writer`, rejecting any non-finite float: the
/// text of [`to_json_bytes_strict`], with no buffer of its own. A failed write
/// is the error; the bytes written before it stay written.
pub fn to_json_writer_strict<W: Write, T: Serialize + ?Sized>(
    value: &T,
    writer: &mut W,
) -> Result<(), serde_json::Error> {
    let mut ser = serde_json::Serializer::with_formatter(writer, PythonFloats);
    value.serialize(RejectNonFinite(&mut ser, Checks::NonFinite))
}

/// Write `value` as JSON to `writer`, rejecting any non-finite float and
/// checking the rules of a user value while it writes: at most
/// [`MAX_VALUE_JSON_DEPTH`] levels of arrays and objects, and no key that only
/// the engine writes (a map key, a field name, a variant name). The text is
/// that of [`to_json_bytes_strict`]. serde_json is built with
/// `unbounded_depth`, so the depth count is the only bound on a nested value.
///
/// The writer does not see a value that breaks a rule past the byte where
/// the value broke it: the encode stops there. Bytes written before stay
/// written.
///
/// Enforced for the standard serde data model: the depth bound and the engine
/// keys, with the error kind of [`super::check_json_bytes_with`] for
/// [`TextRule::UserValue`](super::TextRule::UserValue) on the same text (a
/// `serde_json::Number` that `arbitrary_precision` writes as a token counts
/// no level; where `serde_json` writes the token struct as an object, it
/// counts one); and non-finite floats and the digit, grammar and
/// finite-float rules of a number token, as the message of
/// [`UserValueEncodeError::Encode`].
///
/// Not enforced: a repeated key of a map (the serializer writes both), and
/// the content of a `serde_json::value::RawValue` (the encode counts one level
/// for it and writes its text as it is). A caller that cannot rule these out
/// for its type checks the written text with
/// [`super::check_json_reader_with`].
///
/// Errors: [`UserValueEncodeError::Rule`] for the first rule broken, with the
/// writer's bytes up to it; [`UserValueEncodeError::Encode`] for any other
/// failure, among them a refused number token and a failed write of `writer`.
pub fn to_json_writer_user_value<W: Write, T: Serialize + ?Sized>(
    value: &T,
    writer: &mut W,
) -> Result<(), UserValueEncodeError> {
    let refused = RefusalSlot::new(None);
    let checks = Checks::UserValue(UserValueChecks {
        open_levels: 0,
        refused: &refused,
    });
    let mut ser = serde_json::Serializer::with_formatter(writer, PythonFloats);
    let outcome = value.serialize(RejectNonFinite(&mut ser, checks));
    match (refused.take(), outcome) {
        (Some(rule), _) => Err(UserValueEncodeError::Rule(rule)),
        (None, Err(error)) => Err(UserValueEncodeError::Encode(error)),
        (None, Ok(())) => Ok(()),
    }
}

/// serde_json's compact formatter, except for floats: a finite float is
/// written as Python's `repr` writes it, which is the text of `json.dumps`
/// (`1e-05`, `1.5e-07`, `1e+16`, `0.0001`, `123.0`). serde_json writes the
/// same shortest digits with another notation (`0.00001`, `1.5e-7`), so a
/// float that the core stores would differ from the one Python stores.
///
/// [`RejectNonFinite`] refuses a non-finite float before the formatter
/// sees it.
struct PythonFloats;

impl serde_json::ser::Formatter for PythonFloats {
    fn write_f32<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        value: f32,
    ) -> std::io::Result<()> {
        with_float_text(value, |text| writer.write_all(text.as_bytes()))
    }

    fn write_f64<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        value: f64,
    ) -> std::io::Result<()> {
        with_float_text(value, |text| writer.write_all(text.as_bytes()))
    }
}

/// A float that a stored text can hold: `f32` or `f64`.
pub(super) trait FloatText: zmij::Float + std::fmt::LowerExp {
    fn is_finite_float(self) -> bool;

    /// Whether Python writes the float without an exponent
    /// ([`PYTHON_FIXED_EXPONENTS`]).
    fn is_written_fixed(self) -> bool;
}

macro_rules! float_text {
    ($($ty:ty),+) => {$(
        impl FloatText for $ty {
            fn is_finite_float(self) -> bool {
                self.is_finite()
            }

            fn is_written_fixed(self) -> bool {
                self == 0.0 || (1e-4..1e16).contains(&self.abs())
            }
        }
    )+};
}

float_text!(f32, f64);

/// Give the text of a finite float, as Python's `repr` writes it, to
/// `take`. The text of a float that has no exponent stands on the stack.
fn with_float_text<F: FloatText, R>(value: F, take: impl FnOnce(&str) -> R) -> R {
    let mut buffer = zmij::Buffer::new();
    let text = buffer.format_finite(value);
    // Both write a float in this range with the shortest digits and at
    // least one digit after the point. Outside it the notations differ.
    match value.is_written_fixed() && !text.contains('e') {
        true => take(text),
        false => take(&python_float_text(&format!("{value:e}"))),
    }
}

/// Append a finite float as Python's `repr` writes it.
pub(super) fn push_float(text: &mut String, value: impl FloatText) {
    with_float_text(value, |float| text.push_str(float));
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

/// Serialize `value` to a `serde_json::Value`, rejecting any non-finite float.
///
/// Unlike `serde_json::to_value`, which routes a non-finite float to
/// `Value::Null`, this fails closed on the first NaN/±Infinity.
pub fn to_json_value_strict<T: Serialize + ?Sized>(
    value: &T,
) -> Result<serde_json::Value, serde_json::Error> {
    value.serialize(RejectNonFinite(
        serde_json::value::Serializer,
        Checks::NonFinite,
    ))
}

/// Why the encode of a user value stopped.
#[derive(Debug, thiserror::Error)]
pub enum UserValueEncodeError {
    /// The value breaks a rule of a stored value.
    #[error(transparent)]
    Rule(#[from] ValueRuleRefused),
    /// The encode failed: a non-finite float, a key that is not text, a
    /// `Serialize` implementation that refused, or a failed write.
    #[error(transparent)]
    Encode(#[from] serde_json::Error),
}

/// The rule of a user value that an encode refused. The texts are those of
/// [`super::strict_read::StrictJsonError`] for the same rule, without a byte
/// offset: the encode does not know where in the text the value stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ValueRuleRefused {
    /// More than [`MAX_VALUE_JSON_DEPTH`] levels of arrays and objects.
    #[error("JSON text is nested deeper than {limit} levels")]
    TooDeep { limit: usize },
    /// An object key that only the engine writes.
    #[error("JSON object holds a reserved engine key")]
    EngineKey,
}

/// The first rule that an encode refused. The serializer adapter reports a
/// refusal to `serde` as a message; this slot keeps the refusal itself, so
/// that the caller of the encode gets the closed type.
type RefusalSlot = RefCell<Option<ValueRuleRefused>>;

/// What an encode checks while it writes.
#[derive(Clone, Copy)]
enum Checks<'c> {
    /// Non-finite floats only.
    NonFinite,
    /// The rules of a user value too: at most [`MAX_VALUE_JSON_DEPTH`]
    /// levels, and no key that only the engine writes.
    UserValue(UserValueChecks<'c>),
}

#[derive(Clone, Copy)]
struct UserValueChecks<'c> {
    /// The arrays and objects that are open around the value being written.
    open_levels: usize,
    refused: &'c RefusalSlot,
}

impl<'c> Checks<'c> {
    /// The checks for the elements of a container that opens `levels` levels
    /// of arrays and objects (a variant writes `{"Name": ...}`: one more
    /// level than its value).
    fn opened<E: ser::Error>(self, levels: usize) -> Result<Checks<'c>, E> {
        match self {
            Self::NonFinite => Ok(self),
            Self::UserValue(user) => {
                let open_levels = user.open_levels + levels;
                match open_levels > MAX_VALUE_JSON_DEPTH {
                    true => Err(user.refuse(ValueRuleRefused::TooDeep {
                        limit: MAX_VALUE_JSON_DEPTH,
                    })),
                    false => Ok(Self::UserValue(UserValueChecks {
                        open_levels,
                        ..user
                    })),
                }
            }
        }
    }

    /// Check an object key that is known as text.
    fn key<E: ser::Error>(self, key: &str) -> Result<(), E> {
        match self {
            Self::NonFinite => Ok(()),
            Self::UserValue(user) => match is_engine_key(key) {
                true => Err(user.refuse(ValueRuleRefused::EngineKey)),
                false => Ok(()),
            },
        }
    }

    /// Check an object key that a `Serialize` implementation writes. A key
    /// that is not text is left to the serializer, which refuses it.
    fn written_key<E: ser::Error, K: ?Sized + Serialize>(self, key: &K) -> Result<(), E> {
        match self {
            Self::NonFinite => Ok(()),
            Self::UserValue(user) => match key.serialize(TextProbe(&mut engine_key_text)) {
                Ok(()) | Err(ProbeStop::NotText | ProbeStop::NumberToken(_)) => Ok(()),
                Err(ProbeStop::EngineKey) => Err(user.refuse(ValueRuleRefused::EngineKey)),
            },
        }
    }
}

impl UserValueChecks<'_> {
    /// Keep the first refusal and give `serde` its message.
    fn refuse<E: ser::Error>(&self, refusal: ValueRuleRefused) -> E {
        let mut slot = self.refused.borrow_mut();
        if slot.is_none() {
            *slot = Some(refusal);
        }
        E::custom(refusal)
    }
}

/// Why the probe of a key stopped.
#[derive(Debug)]
enum ProbeStop {
    /// The key is text that only the engine writes.
    EngineKey,
    /// The text is not the text of a number that a stored value may hold.
    NumberToken(NumberTokenRefused),
    /// The value is not text (or the probe does not read its kind).
    NotText,
}

impl std::fmt::Display for ProbeStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EngineKey => formatter.write_str("an engine key"),
            Self::NumberToken(refused) => std::fmt::Display::fmt(refused, formatter),
            Self::NotText => formatter.write_str("a value that is not text"),
        }
    }
}

impl std::error::Error for ProbeStop {}

impl ser::Error for ProbeStop {
    fn custom<T: std::fmt::Display>(_message: T) -> Self {
        Self::NotText
    }
}

/// A serializer that reads the text of a value and writes nothing: it gives
/// the text to its rule. A value that is not text is [`ProbeStop::NotText`].
struct TextProbe<'rule>(&'rule mut dyn FnMut(&str) -> Result<(), ProbeStop>);

/// Give the text of `value` to `take`. `None` for a value that is not text.
pub(super) fn text_of_token<T: ?Sized + Serialize, R>(
    value: &T,
    take: impl FnOnce(&str) -> R,
) -> Option<R> {
    let mut take = Some(take);
    let mut taken: Option<R> = None;
    let mut rule = |text: &str| {
        taken = take.take().map(|take| take(text));
        Ok(())
    };
    match value.serialize(TextProbe(&mut rule)) {
        Ok(()) => taken,
        Err(ProbeStop::EngineKey | ProbeStop::NumberToken(_) | ProbeStop::NotText) => None,
    }
}

/// The rule of the probe of a map key: it stops with
/// [`ProbeStop::EngineKey`] for a key that only the engine writes.
fn engine_key_text(text: &str) -> Result<(), ProbeStop> {
    match is_engine_key(text) {
        true => Err(ProbeStop::EngineKey),
        false => Ok(()),
    }
}

macro_rules! probe_not_text {
    ($($method:ident($argument:ty);)*) => {
        $(
            fn $method(self, _value: $argument) -> Result<(), ProbeStop> {
                Err(ProbeStop::NotText)
            }
        )*
    };
}

impl Serializer for TextProbe<'_> {
    type Ok = ();
    type Error = ProbeStop;
    type SerializeSeq = ser::Impossible<(), ProbeStop>;
    type SerializeTuple = ser::Impossible<(), ProbeStop>;
    type SerializeTupleStruct = ser::Impossible<(), ProbeStop>;
    type SerializeTupleVariant = ser::Impossible<(), ProbeStop>;
    type SerializeMap = ser::Impossible<(), ProbeStop>;
    type SerializeStruct = ser::Impossible<(), ProbeStop>;
    type SerializeStructVariant = ser::Impossible<(), ProbeStop>;

    probe_not_text! {
        serialize_bool(bool);
        serialize_i8(i8);
        serialize_i16(i16);
        serialize_i32(i32);
        serialize_i64(i64);
        serialize_i128(i128);
        serialize_u8(u8);
        serialize_u16(u16);
        serialize_u32(u32);
        serialize_u64(u64);
        serialize_u128(u128);
        serialize_f32(f32);
        serialize_f64(f64);
        serialize_char(char);
        serialize_bytes(&[u8]);
    }

    fn serialize_str(self, value: &str) -> Result<(), ProbeStop> {
        (self.0)(value)
    }

    fn collect_str<T: ?Sized + std::fmt::Display>(self, value: &T) -> Result<(), ProbeStop> {
        (self.0)(&value.to_string())
    }

    fn serialize_none(self) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, _value: &T) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_unit(self) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), ProbeStop> {
        (self.0)(variant)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), ProbeStop> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleStruct, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, ProbeStop> {
        Err(ProbeStop::NotText)
    }
}

fn non_finite_error<E: ser::Error>(kind: &str, repr: &str) -> E {
    E::custom(format!(
        "non-finite {kind} float ({repr}) is not valid JSON; RFC 8259 forbids NaN and Infinity",
    ))
}

/// A transparent serializer that rejects non-finite floats, checks the
/// rules in its [`Checks`], and forwards everything else to `S`.
struct RejectNonFinite<'c, S>(S, Checks<'c>);

/// Wraps a value so it is (re)serialized through [`RejectNonFinite`], carrying
/// the checks into nested elements/fields/keys/values.
struct Wrap<'a, 'c, T: ?Sized>(&'a T, Checks<'c>);

impl<T: ?Sized + Serialize> Serialize for Wrap<'_, '_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(RejectNonFinite(serializer, self.1))
    }
}

impl<'c, S: Serializer> Serializer for RejectNonFinite<'c, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = RejectNonFinite<'c, S::SerializeSeq>;
    type SerializeTuple = RejectNonFinite<'c, S::SerializeTuple>;
    type SerializeTupleStruct = RejectNonFinite<'c, S::SerializeTupleStruct>;
    type SerializeTupleVariant = RejectNonFinite<'c, S::SerializeTupleVariant>;
    type SerializeMap = RejectNonFinite<'c, S::SerializeMap>;
    type SerializeStruct = RejectNonFiniteStruct<'c, S>;
    type SerializeStructVariant = RejectNonFinite<'c, S::SerializeStructVariant>;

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
        // serde_json writes the bytes as an array of numbers: one level.
        let _inside = self.1.opened::<Self::Error>(1)?;
        self.0.serialize_bytes(v)
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_none()
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_some(&Wrap(value, self.1))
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
        self.0.serialize_newtype_struct(name, &Wrap(value, self.1))
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        // The variant writes `{"Name": value}`: one object around the value.
        let inside = self.1.opened::<Self::Error>(1)?;
        inside.key::<Self::Error>(variant)?;
        self.0
            .serialize_newtype_variant(name, variant_index, variant, &Wrap(value, inside))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        let inside = self.1.opened::<Self::Error>(1)?;
        Ok(RejectNonFinite(self.0.serialize_seq(len)?, inside))
    }
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        let inside = self.1.opened::<Self::Error>(1)?;
        Ok(RejectNonFinite(self.0.serialize_tuple(len)?, inside))
    }
    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        let inside = self.1.opened::<Self::Error>(1)?;
        Ok(RejectNonFinite(
            self.0.serialize_tuple_struct(name, len)?,
            inside,
        ))
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        // The variant writes `{"Name": [...]}`: an object, then an array.
        let object = self.1.opened::<Self::Error>(1)?;
        object.key::<Self::Error>(variant)?;
        let inside = object.opened::<Self::Error>(1)?;
        Ok(RejectNonFinite(
            self.0
                .serialize_tuple_variant(name, variant_index, variant, len)?,
            inside,
        ))
    }
    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        let inside = self.1.opened::<Self::Error>(1)?;
        Ok(RejectNonFinite(self.0.serialize_map(len)?, inside))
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
                let inside = self.1.opened::<Self::Error>(1)?;
                Ok(RejectNonFiniteStruct::Fields {
                    inner: self.0.serialize_struct(name, len)?,
                    checks: inside,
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
        let object = self.1.opened::<Self::Error>(1)?;
        object.key::<Self::Error>(variant)?;
        let inside = object.opened::<Self::Error>(1)?;
        Ok(RejectNonFinite(
            self.0
                .serialize_struct_variant(name, variant_index, variant, len)?,
            inside,
        ))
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

impl<S: SerializeSeq> SerializeSeq for RejectNonFinite<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_element(&Wrap(value, self.1))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeTuple> SerializeTuple for RejectNonFinite<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_element(&Wrap(value, self.1))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeTupleStruct> SerializeTupleStruct for RejectNonFinite<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_field(&Wrap(value, self.1))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeTupleVariant> SerializeTupleVariant for RejectNonFinite<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_field(&Wrap(value, self.1))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

impl<S: SerializeMap> SerializeMap for RejectNonFinite<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        self.1.written_key::<Self::Error, _>(key)?;
        self.0.serialize_key(&Wrap(key, self.1))
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_value(&Wrap(value, self.1))
    }
    fn serialize_entry<K: ?Sized + Serialize, V: ?Sized + Serialize>(
        &mut self,
        key: &K,
        value: &V,
    ) -> Result<(), Self::Error> {
        self.1.written_key::<Self::Error, _>(key)?;
        self.0
            .serialize_entry(&Wrap(key, self.1), &Wrap(value, self.1))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

/// The name that `serde_json` gives the struct and the one field of a
/// `serde_json::Number` when `arbitrary_precision` is on in any crate of the
/// build graph (`serde_json::number::TOKEN`).
pub(super) const NUMBER_TOKEN: &str = "$serde_json::private::Number";

/// What `serde_json` writes for a struct of the name [`NUMBER_TOKEN`] that
/// holds the text `1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenForm {
    /// The number `1`: `serde_json` runs with `arbitrary_precision`, and the
    /// struct is the text of one number.
    Number,
    /// An object with one string field: `serde_json` runs without the
    /// feature, and the struct is an ordinary struct.
    Object,
}

/// A struct of the token name that holds the text `1`, for the probe of
/// [`token_form`].
struct TokenProbe;

impl Serialize for TokenProbe {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
        token.serialize_field(NUMBER_TOKEN, "1")?;
        token.end()
    }
}

static TOKEN_FORM: OnceLock<TokenForm> = OnceLock::new();

/// How `serde_json` writes a struct of the token name in this process. Core
/// cannot see the `arbitrary_precision` flag of `serde_json` when it
/// compiles (another crate of the build graph may turn it on), so the first
/// call writes the probe through `serde_json` and keeps the answer. Writing
/// the probe to a `String` has no failure; one would be a defect of
/// `serde_json`, and ends the call loud.
pub(crate) fn token_form() -> TokenForm {
    *TOKEN_FORM.get_or_init(|| {
        let text = serde_json::to_string(&TokenProbe)
            .expect("serde_json writes a struct that holds the text 1");
        match text.as_str() {
            "1" => TokenForm::Number,
            _ => TokenForm::Object,
        }
    })
}

/// A checked number token and how it is written.
#[derive(Debug, Clone, Copy)]
pub(super) enum CheckedNumber {
    /// A float: written with `serialize_f64`.
    Float(f64),
    /// An integer that an `i64` holds (`-0` is `0`).
    Signed(i64),
    /// An integer above `i64::MAX` that a `u64` holds.
    Unsigned(u64),
    /// An integer that no 64-bit type holds: the token goes on with its
    /// digits.
    Digits,
}

/// Sort a number token that passed [`check_number_token`] by how it is
/// written. Pure.
fn checked_number(text: &str, kind: NumberKind) -> CheckedNumber {
    match kind {
        NumberKind::Float(float) => CheckedNumber::Float(float),
        NumberKind::Integer => match (text.parse::<i64>(), text.parse::<u64>()) {
            (Ok(signed), _) => CheckedNumber::Signed(signed),
            (Err(_), Ok(unsigned)) => CheckedNumber::Unsigned(unsigned),
            (Err(_), Err(_)) => CheckedNumber::Digits,
        },
    }
}

/// The sub-serializer of a struct under [`RejectNonFinite`].
enum RejectNonFiniteStruct<'c, S: Serializer> {
    /// Named fields: an object, one level.
    Fields {
        inner: S::SerializeStruct,
        checks: Checks<'c>,
    },
    /// The text of one number, in the field [`NUMBER_TOKEN`]. The serializer
    /// is held until the field arrives: a float is written as a float, so
    /// that its bytes do not depend on whether `serde_json` writes a number
    /// as its text.
    NumberToken {
        serializer: Option<S>,
        written: Option<S::Ok>,
    },
}

impl<S: Serializer> SerializeStruct for RejectNonFiniteStruct<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        match self {
            Self::Fields { inner, checks } => {
                checks.key::<Self::Error>(key)?;
                inner.serialize_field(key, &Wrap(value, *checks))
            }
            Self::NumberToken {
                serializer,
                written,
            } => {
                let number = number_token_field::<Self::Error, T>(key, value)?;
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
            Self::Fields { inner, .. } => inner.skip_field(key),
            Self::NumberToken { .. } => Ok(()),
        }
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        match self {
            Self::Fields { inner, .. } => inner.end(),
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

/// Check the one field of a number token: its name is [`NUMBER_TOKEN`] and
/// its value is the text of a number that a stored value may hold. Gives the
/// number, sorted by how it is written.
pub(super) fn number_token_field<E: ser::Error, T: ?Sized + Serialize>(
    key: &str,
    value: &T,
) -> Result<CheckedNumber, E> {
    if key != NUMBER_TOKEN {
        return Err(E::custom(format!(
            "a number token holds the field {NUMBER_TOKEN}, not {key}"
        )));
    }
    let mut found: Option<CheckedNumber> = None;
    let mut rule = |text: &str| match check_number_token(text) {
        Ok(kind) => {
            found = Some(checked_number(text, kind));
            Ok(())
        }
        Err(refused) => Err(ProbeStop::NumberToken(refused)),
    };
    match value.serialize(TextProbe(&mut rule)) {
        Ok(()) => found.ok_or_else(|| E::custom("a number token does not hold text")),
        Err(ProbeStop::NumberToken(refused)) => {
            Err(E::custom(format!("a number is refused: {refused}")))
        }
        Err(ProbeStop::EngineKey | ProbeStop::NotText) => {
            Err(E::custom("a number token does not hold text"))
        }
    }
}

impl<S: SerializeStructVariant> SerializeStructVariant for RejectNonFinite<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.1.key::<Self::Error>(key)?;
        self.0.serialize_field(key, &Wrap(value, self.1))
    }
    fn skip_field(&mut self, key: &'static str) -> Result<(), Self::Error> {
        self.0.skip_field(key)
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}

#[cfg(test)]
mod tests {
    use super::{to_json_bytes_strict, to_json_value_strict};
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;

    /// The strict encoder's text of `value`.
    fn to_json_string<T: Serialize + ?Sized>(value: &T) -> Result<String, serde_json::Error> {
        to_json_bytes_strict(value)
            .map(|bytes| String::from_utf8(bytes).expect("serde_json writes UTF-8"))
    }

    /// `serde_json/arbitrary_precision` re-routes every number through a map
    /// token, which every serde buffering path then rejects for a typed float.
    /// The flag applies to the whole build graph, so turning it on here would
    /// break `#[serde(flatten)]`, `#[serde(tag)]` and `#[serde(untagged)]`
    /// containers in consumer crates that horsies never sees. It stays behind
    /// the off-by-default `arbitrary-precision` feature.
    #[cfg(not(feature = "arbitrary-precision"))]
    #[test]
    fn default_build_leaves_serde_buffering_paths_usable_for_floats() {
        #[derive(Deserialize)]
        struct Area {
            rooms: f64,
        }

        #[derive(Deserialize)]
        #[serde(tag = "category")]
        enum Tagged {
            Flat(Area),
        }

        #[derive(Deserialize)]
        struct Flattened {
            #[serde(flatten)]
            area: Area,
        }

        let tagged: Tagged =
            serde_json::from_str(r#"{"category":"Flat","rooms":1.5}"#).expect("tagged enum");
        let Tagged::Flat(area) = tagged;
        assert_eq!(area.rooms, 1.5);

        let flattened: Flattened =
            serde_json::from_str(r#"{"rooms":1.5}"#).expect("flattened struct");
        assert_eq!(flattened.area.rooms, 1.5);
    }

    #[derive(Serialize, Deserialize)]
    struct Metric {
        name: String,
        value: f64,
    }

    #[derive(Serialize)]
    struct Nested {
        inner: Vec<Metric>,
        ratio: f32,
    }

    #[test]
    fn finite_floats_serialize_identically_to_serde_json() {
        let m = Metric {
            name: "ok".to_owned(),
            value: 1.5,
        };
        let strict = to_json_bytes_strict(&m).expect("finite serializes");
        let plain = serde_json::to_vec(&m).expect("serde_json");
        assert_eq!(strict, plain, "finite output must be byte-identical");
    }

    /// Each float is written as Python 3.13's `json.dumps` writes it (the
    /// texts come from `json.dumps(value)`), and reads back to itself.
    #[test]
    fn floats_are_written_as_python_writes_them() {
        let table: [(f64, &str); 20] = [
            (0.1, "0.1"),
            (123.0, "123.0"),
            (-0.0, "-0.0"),
            (0.0, "0.0"),
            (-2.5, "-2.5"),
            (12.5, "12.5"),
            (1_234_567.0, "1234567.0"),
            (0.0001, "0.0001"),
            (1e-05, "1e-05"),
            (2.5e-05, "2.5e-05"),
            (1.5e-07, "1.5e-07"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.2345e22, "1.2345e+22"),
            (123_456_789_012_345_680.0, "1.2345678901234568e+17"),
            (1e100, "1e+100"),
            (-1e-300, "-1e-300"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (0.300_000_000_000_000_04, "0.30000000000000004"),
        ];
        for (value, python) in table {
            let text = to_json_string(&value).expect("a finite float encodes");
            assert_eq!(text, python, "{value:e}");
            let back: f64 = serde_json::from_str(&text).expect("the text reads back");
            assert_eq!(back.to_bits(), value.to_bits(), "{python}");
        }
    }

    /// An `f32` takes the same notation, with its own shortest digits.
    #[test]
    fn an_f32_is_written_in_python_notation() {
        assert_eq!(to_json_string(&0.1_f32).unwrap(), "0.1");
        assert_eq!(to_json_string(&1e-7_f32).unwrap(), "1e-07");
        assert_eq!(to_json_string(&2.0_f32).unwrap(), "2.0");
    }

    /// A float inside a `serde_json::Value` takes the same notation.
    #[test]
    fn a_float_inside_a_json_value_is_written_in_python_notation() {
        let value = serde_json::json!({"f": 1e-05, "g": [1e16, 0.5]});
        assert_eq!(
            to_json_string(&value).unwrap(),
            r#"{"f":1e-05,"g":[1e+16,0.5]}"#
        );
    }

    #[test]
    fn f64_max_and_min_round_trip() {
        for value in [f64::MAX, f64::MIN, f64::MIN_POSITIVE, 0.0, -0.0] {
            let m = Metric {
                name: "edge".to_owned(),
                value,
            };
            let bytes = to_json_bytes_strict(&m).expect("finite edge serializes");
            let back: Metric = serde_json::from_slice(&bytes).expect("round-trip");
            assert_eq!(back.value.to_bits(), value.to_bits());
        }
    }

    #[test]
    fn nan_in_struct_field_is_rejected() {
        let m = Metric {
            name: "bad".to_owned(),
            value: f64::NAN,
        };
        let err = to_json_bytes_strict(&m).expect_err("NaN must be rejected");
        assert!(err.to_string().contains("non-finite"), "{err}");
    }

    #[test]
    fn infinity_variants_are_rejected() {
        for value in [f64::INFINITY, f64::NEG_INFINITY] {
            let m = Metric {
                name: "bad".to_owned(),
                value,
            };
            assert!(
                to_json_value_strict(&m).is_err(),
                "±Infinity must be rejected"
            );
        }
    }

    #[test]
    fn non_finite_f32_is_rejected() {
        let n = Nested {
            inner: vec![],
            ratio: f32::INFINITY,
        };
        let err = to_json_bytes_strict(&n).expect_err("non-finite f32 must be rejected");
        assert!(err.to_string().contains("non-finite"), "{err}");
    }

    #[test]
    fn non_finite_is_rejected_at_any_depth() {
        // Nested inside a Vec inside a struct.
        let n = Nested {
            inner: vec![Metric {
                name: "deep".to_owned(),
                value: f64::NAN,
            }],
            ratio: 1.0,
        };
        assert!(
            to_json_bytes_strict(&n).is_err(),
            "nested NaN must be rejected"
        );

        // Inside a map value.
        let mut map: HashMap<String, f64> = HashMap::new();
        map.insert("k".to_owned(), f64::INFINITY);
        assert!(
            to_json_value_strict(&map).is_err(),
            "map-value Inf must be rejected"
        );

        // As a bare positional value (top-level).
        assert!(
            to_json_bytes_strict(&f64::NAN).is_err(),
            "top-level NaN must be rejected"
        );
    }

    #[test]
    fn integers_and_strings_pass_through() {
        // i128/u128 must not regress to the trait's "unsupported" default.
        let big: i128 = i128::MAX;
        assert_eq!(
            to_json_bytes_strict(&big).unwrap(),
            serde_json::to_vec(&big).unwrap()
        );
        let s = "hello";
        assert_eq!(
            to_json_bytes_strict(&s).unwrap(),
            serde_json::to_vec(&s).unwrap()
        );
    }

    /// The rules of a user value, checked while the value is written.
    mod user_value_rules {
        use std::collections::BTreeMap;

        use serde::Serialize;

        use super::super::{
            to_json_bytes_strict, to_json_writer_strict, to_json_writer_user_value, token_form,
            TokenForm, UserValueEncodeError, ValueRuleRefused,
        };
        use crate::core::codec::{
            check_json_bytes_with, StrictJsonError, TextRule, MAX_INT_DIGITS, MAX_VALUE_JSON_DEPTH,
        };

        fn nested(levels: usize) -> serde_json::Value {
            let mut value = serde_json::json!([1]);
            for _ in 1..levels {
                value = serde_json::Value::Array(vec![value]);
            }
            value
        }

        fn encoded<T: Serialize>(value: &T) -> Result<Vec<u8>, UserValueEncodeError> {
            let mut bytes = Vec::new();
            to_json_writer_user_value(value, &mut bytes)?;
            Ok(bytes)
        }

        /// Whether `serde_json` of this process writes a struct of the token
        /// name as a number (it runs with `arbitrary_precision`). The tests
        /// of the token arm gate on what `serde_json` does, not on the
        /// feature flag of core: another crate of a workspace build can turn
        /// the flag of `serde_json` on.
        fn token_is_a_number() -> bool {
            match token_form() {
                TokenForm::Number => true,
                TokenForm::Object => false,
            }
        }

        /// A value at the depth bound is written; one level deeper is the
        /// refusal, with the bytes before it written.
        #[test]
        fn the_depth_bound_is_the_bound_of_a_user_value() {
            let at_bound = encoded(&nested(MAX_VALUE_JSON_DEPTH)).expect("the bound is allowed");
            assert_eq!(
                at_bound,
                to_json_bytes_strict(&nested(MAX_VALUE_JSON_DEPTH)).unwrap()
            );
            match encoded(&nested(MAX_VALUE_JSON_DEPTH + 1)) {
                Err(UserValueEncodeError::Rule(ValueRuleRefused::TooDeep { limit })) => {
                    assert_eq!(limit, MAX_VALUE_JSON_DEPTH);
                }
                other => panic!("the level past the bound was not refused: {other:?}"),
            }
        }

        #[test]
        fn an_engine_key_is_refused_in_a_map_a_struct_and_a_variant() {
            #[derive(Serialize)]
            #[allow(non_snake_case, dead_code)]
            struct Holds {
                __h_task_result__: u8,
            }

            #[derive(Serialize)]
            #[allow(non_snake_case, non_camel_case_types, dead_code)]
            enum Named {
                __horsies_variant(u8),
                Tuple(u8, u8),
                Struct { __builtin_task_code__: u8 },
            }

            let by_map: BTreeMap<String, u8> = BTreeMap::from([("__h_x".to_owned(), 1)]);
            let inside_array = serde_json::json!([{ "ok": [{ "__builtin_task_code__": 1 }] }]);
            let results = [
                encoded(&by_map),
                encoded(&Holds {
                    __h_task_result__: 1,
                }),
                encoded(&Named::__horsies_variant(1)),
                encoded(&Named::Struct {
                    __builtin_task_code__: 1,
                }),
                encoded(&inside_array),
            ];
            for result in results {
                assert!(
                    matches!(
                        result,
                        Err(UserValueEncodeError::Rule(ValueRuleRefused::EngineKey))
                    ),
                    "{result:?}"
                );
            }
            // A value that holds the key text, and a key that only starts like
            // one, are not engine keys.
            assert!(encoded(&serde_json::json!({ "note": "__h_task_result__" })).is_ok());
            assert!(encoded(&serde_json::json!({ "_h_x": 1, "h__": 2 })).is_ok());
            assert!(encoded(&Named::Tuple(1, 2)).is_ok());
        }

        /// A key that is not text is the serializer's refusal, not a rule.
        #[test]
        fn a_key_that_is_not_text_is_left_to_the_serializer() {
            let by_number: BTreeMap<(u8, u8), u8> = BTreeMap::from([((1, 2), 3)]);
            assert!(matches!(
                encoded(&by_number),
                Err(UserValueEncodeError::Encode(_))
            ));
            let by_integer: BTreeMap<u8, u8> = BTreeMap::from([(1, 3)]);
            assert_eq!(encoded(&by_integer).unwrap(), br#"{"1":3}"#);
        }

        /// The levels that the text of a value has are the levels that the
        /// encode counts: a variant writes one object around its value, a
        /// tuple or struct variant two.
        #[test]
        fn the_levels_counted_while_writing_are_the_levels_of_the_text() {
            #[derive(Serialize)]
            enum Chain {
                End,
                Newtype(Box<Chain>),
                Tuple(u8, Box<Chain>),
                Struct { next: Box<Chain> },
            }

            fn chain(links: usize, link: fn(Box<Chain>) -> Chain) -> Chain {
                (0..links).fold(Chain::End, |inner, _| link(Box::new(inner)))
            }

            let makers: [fn(Box<Chain>) -> Chain; 3] = [
                Chain::Newtype,
                |inner| Chain::Tuple(0, inner),
                |inner| Chain::Struct { next: inner },
            ];
            for make in makers {
                for links in [10, 49, 50, 51, 66, 67, 68, 99, 100, 101, 150, 201] {
                    let value = chain(links, make);
                    let text = to_json_bytes_strict(&value).unwrap();
                    let by_text = check_json_bytes_with(&text, TextRule::UserValue);
                    let by_encode = encoded(&value);
                    match (by_text, by_encode) {
                        (Ok(()), Ok(_)) => {}
                        (
                            Err(StrictJsonError::TooDeep { limit }),
                            Err(UserValueEncodeError::Rule(ValueRuleRefused::TooDeep {
                                limit: encode_limit,
                            })),
                        ) => assert_eq!(limit, encode_limit),
                        (by_text, by_encode) => panic!(
                            "{links} links: the check of the text gave {by_text:?}, the encode \
                             gave {by_encode:?}"
                        ),
                    }
                }
            }
        }

        /// A leaf inside `arrays` arrays, written by its own `Serialize`.
        struct Inside<'a, L> {
            arrays: usize,
            leaf: &'a L,
        }

        impl<L: Serialize> Serialize for Inside<'_, L> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq;
                match self.arrays {
                    0 => self.leaf.serialize(serializer),
                    arrays => {
                        let mut seq = serializer.serialize_seq(Some(1))?;
                        seq.serialize_element(&Inside {
                            arrays: arrays - 1,
                            leaf: self.leaf,
                        })?;
                        seq.end()
                    }
                }
            }
        }

        /// The bytes of a `serialize_bytes` call: serde_json writes an array.
        struct Bytes;

        impl Serialize for Bytes {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bytes(&[1, 2])
            }
        }

        /// A `serialize_bytes` leaf inside 199 levels is accepted; inside 200
        /// it is refused with the error that the read side gives.
        #[test]
        fn bytes_are_one_level_like_the_text() {
            let at_bound = Inside {
                arrays: MAX_VALUE_JSON_DEPTH - 1,
                leaf: &Bytes,
            };
            let text = encoded(&at_bound).expect("bytes inside 199 levels make 200");
            assert_eq!(check_json_bytes_with(&text, TextRule::UserValue), Ok(()));
            let past_bound = Inside {
                arrays: MAX_VALUE_JSON_DEPTH,
                leaf: &Bytes,
            };
            let text = to_json_bytes_strict(&past_bound).unwrap();
            let by_text = check_json_bytes_with(&text, TextRule::UserValue);
            assert_eq!(
                by_text,
                Err(StrictJsonError::TooDeep {
                    limit: MAX_VALUE_JSON_DEPTH
                })
            );
            match encoded(&past_bound) {
                Err(UserValueEncodeError::Rule(ValueRuleRefused::TooDeep { limit })) => {
                    assert_eq!(limit, MAX_VALUE_JSON_DEPTH);
                }
                other => panic!("bytes inside 200 levels were not refused: {other:?}"),
            }
        }

        /// `serde_json::Number` under `arbitrary_precision`: a struct of this
        /// name with one field of this name that holds the text of the number.
        const NUMBER_TOKEN: &str = "$serde_json::private::Number";

        struct NumberToken(&'static str);

        impl Serialize for NumberToken {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStruct;
                let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
                token.serialize_field(NUMBER_TOKEN, self.0)?;
                token.end()
            }
        }

        /// The token opens no level and holds a number that the strict read
        /// accepts: the rule of the reader, in the encode.
        #[test]
        fn a_number_token_opens_no_level_and_holds_a_number() {
            if !token_is_a_number() {
                return;
            }
            let token_inside = |arrays: usize, text: &'static str| {
                encoded(&Inside {
                    arrays,
                    leaf: &NumberToken(text),
                })
            };
            assert!(token_inside(MAX_VALUE_JSON_DEPTH, "1").is_ok());
            assert!(matches!(
                token_inside(MAX_VALUE_JSON_DEPTH + 1, "1"),
                Err(UserValueEncodeError::Rule(ValueRuleRefused::TooDeep { .. }))
            ));
            for accepted in ["0", "-12", "1.5", "-0.25e3", "1e308", "5e-324", "1E+2"] {
                assert!(token_inside(0, accepted).is_ok(), "{accepted}");
            }
            let at_limit: &'static str = "9".repeat(MAX_INT_DIGITS).leak();
            let over_limit: &'static str = "9".repeat(MAX_INT_DIGITS + 1).leak();
            assert!(token_inside(0, at_limit).is_ok());
            let refused = [over_limit, "1e400", "-1e400", "1.5.5", "abc"];
            for text in refused {
                match token_inside(0, text) {
                    Err(UserValueEncodeError::Encode(error)) => {
                        assert!(error.to_string().contains("a number is refused"), "{error}");
                    }
                    other => panic!("the number text was not refused: {other:?}"),
                }
                let mut sink = Vec::new();
                let strict = to_json_writer_strict(&NumberToken(text), &mut sink);
                assert!(strict.is_err(), "the strict writer wrote a refused number");
            }
            // The reader refuses the same texts, with the same rules.
            assert!(matches!(
                check_json_bytes_with(over_limit.as_bytes(), TextRule::UserValue),
                Err(StrictJsonError::IntegerTooLong { .. })
            ));
            assert!(matches!(
                check_json_bytes_with(b"1e400", TextRule::UserValue),
                Err(StrictJsonError::NonFiniteFloat { .. })
            ));
        }

        /// Where `serde_json` writes the token as a number, the token is
        /// written as the number.
        #[test]
        fn a_number_token_is_written_as_its_text() {
            if !token_is_a_number() {
                return;
            }
            let value = Inside {
                arrays: 2,
                leaf: &NumberToken("1.5"),
            };
            assert_eq!(encoded(&value).unwrap(), b"[[1.5]]");
            assert_eq!(
                encoded(&value).unwrap(),
                to_json_bytes_strict(&value).unwrap()
            );
        }

        /// A token whose text has a fraction or an exponent is written as the
        /// float it reads as, in the notation of every other float: the
        /// stored bytes do not depend on whether `serde_json` keeps the text
        /// of a number.
        #[test]
        fn a_float_token_is_written_in_python_notation() {
            if !token_is_a_number() {
                return;
            }
            let table = [
                ("1e-05", "1e-05"),
                ("0.00001", "1e-05"),
                ("1E5", "100000.0"),
                ("0.1", "0.1"),
                ("1.0", "1.0"),
                ("-0.0", "-0.0"),
                ("1e16", "1e+16"),
                ("1.5E-7", "1.5e-07"),
                ("12345678901234567890.5", "1.2345678901234567e+19"),
            ];
            for (text, expected) in table {
                let written = encoded(&NumberToken(text)).expect(text);
                assert_eq!(String::from_utf8(written).unwrap(), expected, "{text}");
                let strict = to_json_bytes_strict(&NumberToken(text)).expect(text);
                assert_eq!(String::from_utf8(strict).unwrap(), expected, "{text}");
            }
        }

        /// Text that is not a JSON number is refused, also where Rust's float
        /// parser reads it.
        #[test]
        fn a_number_token_holds_the_json_number_grammar() {
            if !token_is_a_number() {
                return;
            }
            let refused = [
                "5.", ".5", "+1", "01", "-01", "1e", "1e+", "1.e5", "-", "", "1 ", "0x10", "inf",
                "NaN", "1_0", "1.5.5", "--1",
            ];
            for text in refused {
                match encoded(&NumberToken(text)) {
                    Err(UserValueEncodeError::Encode(error)) => {
                        assert!(error.to_string().contains("a number is refused"), "{text}");
                    }
                    other => panic!("`{text}` was not refused: {other:?}"),
                }
            }
        }

        /// Where `serde_json` has no `arbitrary_precision`, a
        /// `serde_json::Value` parsed from a text holds an `i64`, a `u64` or
        /// an `f64`: an integer above `u64::MAX` becomes the nearest `f64`,
        /// `-0` becomes a float, and a text that no `f64` holds is a read
        /// error. The bytes of the plain path.
        #[test]
        fn a_value_without_the_feature_writes_what_the_float_holds() {
            if token_is_a_number() {
                return;
            }
            let table = [
                ("-0", "-0.0"),
                ("0", "0"),
                ("1E5", "100000.0"),
                ("1e-05", "1e-05"),
                ("0.1", "0.1"),
                ("1.0", "1.0"),
                ("18446744073709551615", "18446744073709551615"),
                ("18446744073709551616", "1.8446744073709552e+19"),
            ];
            for (text, expected) in table {
                let value: serde_json::Value = serde_json::from_str(text).expect(text);
                let written = encoded(&value).expect(text);
                assert_eq!(String::from_utf8(written).unwrap(), expected, "{text}");
            }
            for text in ["1e400".to_owned(), "9".repeat(MAX_INT_DIGITS + 1)] {
                assert!(serde_json::from_str::<serde_json::Value>(&text).is_err());
            }
        }

        /// Where `serde_json` has `arbitrary_precision`, a `serde_json::Value`
        /// parsed from a text is written with the float notation of the plain
        /// path, and an integer keeps its digits (`-0` is `0`).
        #[test]
        fn a_value_with_the_feature_on_keeps_integer_digits_and_writes_floats_in_python_notation() {
            if !token_is_a_number() {
                return;
            }
            let big = "18446744073709551616";
            let digits_4300: &'static str = "9".repeat(MAX_INT_DIGITS).leak();
            let table: [(&str, &str); 9] = [
                ("-0", "0"),
                ("0", "0"),
                ("1E5", "100000.0"),
                ("1e-05", "1e-05"),
                ("0.1", "0.1"),
                ("1.0", "1.0"),
                (big, big),
                ("-18446744073709551616", "-18446744073709551616"),
                (digits_4300, digits_4300),
            ];
            for (text, expected) in table {
                let value: serde_json::Value = serde_json::from_str(text).expect(text);
                let written = encoded(&value).expect(text);
                assert_eq!(String::from_utf8(written).unwrap(), expected, "{text}");
            }
            let over = "9".repeat(MAX_INT_DIGITS + 1);
            let refused: Result<serde_json::Value, _> = serde_json::from_str(&over);
            assert!(encoded(&refused.expect("parses")).is_err());
            let huge: Result<serde_json::Value, _> = serde_json::from_str("1e400");
            assert!(encoded(&huge.expect("parses")).is_err());
        }

        /// A struct of the token name that is not a number token is refused.
        #[test]
        fn a_struct_of_the_token_name_holds_only_the_text_of_a_number() {
            if !token_is_a_number() {
                return;
            }
            struct WrongField;
            struct NotText;

            impl Serialize for WrongField {
                fn serialize<S: serde::Serializer>(
                    &self,
                    serializer: S,
                ) -> Result<S::Ok, S::Error> {
                    use serde::ser::SerializeStruct;
                    let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
                    token.serialize_field("other", "1")?;
                    token.end()
                }
            }

            impl Serialize for NotText {
                fn serialize<S: serde::Serializer>(
                    &self,
                    serializer: S,
                ) -> Result<S::Ok, S::Error> {
                    use serde::ser::SerializeStruct;
                    let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
                    token.serialize_field(NUMBER_TOKEN, &1_u8)?;
                    token.end()
                }
            }

            assert!(matches!(
                encoded(&WrongField),
                Err(UserValueEncodeError::Encode(_))
            ));
            assert!(matches!(
                encoded(&NotText),
                Err(UserValueEncodeError::Encode(_))
            ));
        }

        /// An integer token that 64 bits hold is written by `serialize_i64` or
        /// `serialize_u64`: `-0` is `0`, as in every client. Where `serde_json`
        /// writes the token as an object, the token is an ordinary struct and
        /// its text is a string.
        #[test]
        fn a_negative_zero_integer_token_is_zero() {
            let table = [
                ("-0", "0"),
                ("0", "0"),
                ("-9223372036854775808", "-9223372036854775808"),
                ("18446744073709551615", "18446744073709551615"),
            ];
            for (text, as_a_number) in table {
                let written =
                    String::from_utf8(encoded(&NumberToken(text)).expect(text)).expect("UTF-8");
                match token_form() {
                    TokenForm::Number => assert_eq!(written, as_a_number, "{text}"),
                    TokenForm::Object => {
                        assert_eq!(written, format!("{{\"{NUMBER_TOKEN}\":\"{text}\"}}"));
                    }
                }
            }
        }

        /// Where `serde_json` writes the token struct as an object, the encode
        /// counts it as one level and gives, for the text it wrote, the
        /// verdict of the check of that text.
        #[test]
        fn a_token_struct_is_an_object_where_serde_json_writes_an_object() {
            if token_is_a_number() {
                return;
            }
            for text in ["1", "abc", "5."] {
                for arrays in [
                    MAX_VALUE_JSON_DEPTH - 2,
                    MAX_VALUE_JSON_DEPTH - 1,
                    MAX_VALUE_JSON_DEPTH,
                ] {
                    let value = Inside {
                        arrays,
                        leaf: &NumberToken(text),
                    };
                    let written = to_json_bytes_strict(&value).expect(text);
                    let by_text = check_json_bytes_with(&written, TextRule::UserValue);
                    let by_encode = encoded(&value);
                    match (by_text, by_encode) {
                        (Ok(()), Ok(bytes)) => assert_eq!(bytes, written, "{text} {arrays}"),
                        (
                            Err(StrictJsonError::TooDeep { limit }),
                            Err(UserValueEncodeError::Rule(ValueRuleRefused::TooDeep {
                                limit: encode_limit,
                            })),
                        ) => assert_eq!(limit, encode_limit),
                        (by_text, by_encode) => panic!(
                            "`{text}` in {arrays} arrays: the check of the text gave \
                             {by_text:?}, the encode gave {by_encode:?}"
                        ),
                    }
                }
            }
        }

        /// At the depth bound a variant opens its object before it names its
        /// key, as the text does: the depth is refused first.
        #[test]
        fn a_variant_at_the_bound_gives_the_error_kind_of_the_text() {
            #[derive(Serialize)]
            #[allow(non_camel_case_types)]
            enum Named {
                __h_variant(u8),
            }

            let value = Inside {
                arrays: MAX_VALUE_JSON_DEPTH,
                leaf: &Named::__h_variant(1),
            };
            let text = to_json_bytes_strict(&value).unwrap();
            assert!(matches!(
                check_json_bytes_with(&text, TextRule::UserValue),
                Err(StrictJsonError::TooDeep { .. })
            ));
            assert!(matches!(
                encoded(&value),
                Err(UserValueEncodeError::Rule(ValueRuleRefused::TooDeep { .. }))
            ));
        }

        /// A failed write is the error of the encode, not a rule.
        #[test]
        fn a_failed_write_is_an_encode_error() {
            struct FailsAfter(usize);

            impl std::io::Write for FailsAfter {
                fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
                    match self.0.checked_sub(buffer.len()) {
                        Some(left) => {
                            self.0 = left;
                            Ok(buffer.len())
                        }
                        None => Err(std::io::Error::other("the sink is full")),
                    }
                }

                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }

            let mut sink = FailsAfter(3);
            let outcome = to_json_writer_user_value(&vec![1_u32; 10], &mut sink);
            assert!(matches!(outcome, Err(UserValueEncodeError::Encode(_))));
        }
    }
}
