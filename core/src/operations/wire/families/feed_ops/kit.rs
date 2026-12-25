//! The parts that the feed and ops calls share on the wire: the closed
//! choices, the request unions, the bounded texts and counts of the answers,
//! and the request of a call with no argument.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::core::cut_text::cut_text_to_bytes;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Int, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{ContractDefect, CoreComponent, DefectCause, DefectSubject, HorsiesDefect};

/// A wire choice over a closed enum of the core: one text per variant, the
/// write and the read from one list.
macro_rules! closed_choice {
    ($(#[$doc:meta])* $wire:ident($core:ty) { $($variant:path => $text:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $wire(pub $core);

        impl $crate::operations::wire::shape::WireShape for $wire {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Choice(&[$($text),+]);
        }

        impl $crate::operations::wire::write::WriteWire for $wire {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let text: &'static str = match self.0 {
                    $($variant => $text),+
                };
                serde_json::Value::String(text.to_owned())
            }
        }

        impl $crate::operations::wire::read::ReadWire for $wire {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                match from.text()? {
                    $($text => Ok(Self($variant)),)+
                    _ => Err(from.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }
    };
}
pub(crate) use closed_choice;

/// The number of texts of a choice, from its shape. Pure.
///
/// Panics for a shape that is no choice: in a constant, that is a compile error.
pub(crate) const fn choice_text_count(shape: &WireType) -> usize {
    let WireType::Choice(texts) = shape else {
        panic!("only a choice has a count of texts")
    };
    texts.len()
}

/// A wire choice over a code of the catalog: its texts are the catalog's own
/// (`as_str`, `from_str_code`, `ALL`).
macro_rules! catalog_choice {
    ($(#[$doc:meta])* $wire:ident($code:ty)) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $wire(pub $code);

        impl $wire {
            /// The text of every code, in the order of the catalog.
            const TEXTS: [&'static str; <$code>::ALL.len()] = {
                let mut texts = [""; <$code>::ALL.len()];
                let mut index = 0;
                while index < texts.len() {
                    texts[index] = <$code>::ALL[index].as_str();
                    index += 1;
                }
                texts
            };
        }

        impl $crate::operations::wire::shape::WireShape for $wire {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Choice(&Self::TEXTS);
        }

        impl $crate::operations::wire::write::WriteWire for $wire {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                serde_json::Value::String(self.0.as_str().to_owned())
            }
        }

        impl $crate::operations::wire::read::ReadWire for $wire {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                <$code>::from_str_code(from.text()?).map(Self).ok_or_else(|| {
                    from.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)
                })
            }
        }
    };
}
pub(crate) use catalog_choice;

/// The object of the variant `variant` of a tagged request: the member
/// `kind` and then the members of the variant. Pure.
pub fn tagged_request(variant: &str, members: Vec<(&str, Value)>) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("kind".to_owned(), Value::String(variant.to_owned()));
    for (name, value) in members {
        // A member that has no value is absent, as the reader takes it.
        if !value.is_null() {
            object.insert(name.to_owned(), value);
        }
    }
    Value::Object(object)
}

/// A request that is one of several variants: a JSON object whose member
/// `kind` names the variant, with the members of that variant after it. The
/// shape and the read come from one list. A value refusal of a member names
/// the argument `$field`.
macro_rules! request_union {
    ($ty:ty, $field:expr, {
        $( $tag:literal { $( $member:ident : $wire:ty ),* $(,)? } => $make:expr ),+ $(,)?
    }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Tagged {
                    tag: "kind",
                    variants: &[
                        $( $crate::operations::wire::shape::WireVariant {
                            tag: $tag,
                            fields: &[
                                $( $crate::operations::wire::shape::WireField {
                                    name: stringify!($member),
                                    ty: <$wire as $crate::operations::wire::shape::WireShape>::SHAPE,
                                    presence: <$wire as $crate::operations::wire::shape::WireShape>::PRESENCE,
                                } ),*
                            ],
                        } ),+
                    ],
                };
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                let kind = from.member("kind")?;
                match kind.text()? {
                    $( $tag => {
                        from.only_members(&["kind" $(, stringify!($member))*])?;
                        $( let $member = $crate::operations::wire::read::read_member::<$wire>(
                            from,
                            stringify!($member),
                            $field,
                        )?; )*
                        Ok($make)
                    } )+
                    _ => Err(kind.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }
    };
}
pub(crate) use request_union;

/// The largest value of a `u32` count on the wire.
pub const UNSIGNED_COUNT_MAXIMUM: i64 = u32::MAX as i64;

/// A count that the core holds as a `u32`.
pub type UnsignedCount = Int<0, UNSIGNED_COUNT_MAXIMUM>;

/// The smallest value of an `i32` on the wire.
pub const I32_MINIMUM: i64 = i32::MIN as i64;

/// The largest value of an `i32` on the wire.
pub const I32_MAXIMUM: i64 = i32::MAX as i64;

/// A number that the core holds as an `i32`.
pub type SignedNumber = Int<I32_MINIMUM, I32_MAXIMUM>;

/// The largest workflow version, as the stored 16-bit column holds it.
pub const VERSION_MAXIMUM: i64 = i16::MAX as i64;

/// A workflow version on the wire in its stored form: 1 to
/// [`VERSION_MAXIMUM`]. A number outside is refused with
/// `COUNT_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredVersion(pub i16);

impl WireShape for StoredVersion {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: VERSION_MAXIMUM,
    };
}

impl ReadWire for StoredVersion {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = Int::<1, VERSION_MAXIMUM>::read(from)?;
        i16::try_from(number.0)
            .map(Self)
            .map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
    }
}

impl WriteWire for StoredVersion {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::from(self.0)
    }
}

/// The count `value` on the wire. Pure.
pub fn count(value: u32) -> UnsignedCount {
    Int(i64::from(value))
}

/// Raises the defect of an answer that does not write as its shape.
pub fn raise_unwritable() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

/// The text `text`, which the core bounds by `MAX` bytes (a stored check or
/// a constructor). A longer text is the defect of an answer that does not
/// write as its shape.
pub fn bounded_text<const MAX: usize>(text: &str) -> Text<MAX> {
    match text.len() <= MAX {
        true => Text(text.to_owned()),
        false => raise_unwritable(),
    }
}

/// The text `text` cut to at most `MAX` bytes on a character boundary: a cut
/// text ends with the truncation mark. Pure.
pub fn cut_text<const MAX: usize>(text: &str) -> Text<MAX> {
    Text(cut_text_to_bytes(text, MAX))
}

/// The request of a call that takes no argument: the empty record `{}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoArguments {}

crate::wire_request!(NoArguments {});
