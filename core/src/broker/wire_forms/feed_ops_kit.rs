//! How types of this layer stand on the wire.

use perennial_core_model::core::cut_text::cut_text_to_bytes;
use perennial_core_model::wire::forms::feed_ops_kit::UNSIGNED_COUNT_MAXIMUM;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use perennial_core_model::wire::scalars::{Int, Text};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use serde_json::Value;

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
        impl perennial_core_model::wire::shape::WireShape for $ty {
            const SHAPE: perennial_core_model::wire::shape::WireType =
                perennial_core_model::wire::shape::WireType::Tagged {
                    tag: "kind",
                    variants: &[
                        $( perennial_core_model::wire::shape::WireVariant {
                            tag: $tag,
                            fields: &[
                                $( perennial_core_model::wire::shape::WireField {
                                    name: stringify!($member),
                                    ty: <$wire as perennial_core_model::wire::shape::WireShape>::SHAPE,
                                    presence: <$wire as perennial_core_model::wire::shape::WireShape>::PRESENCE,
                                } ),*
                            ],
                        } ),+
                    ],
                };
        }

        impl perennial_core_model::wire::read::ReadWire for $ty {
            fn read(
                from: &perennial_core_model::wire::read::Reader<'_>,
            ) -> Result<Self, perennial_core_model::wire::read::ReadFailure> {
                let kind = from.member("kind")?;
                match kind.text()? {
                    $( $tag => {
                        from.only_members(&["kind" $(, stringify!($member))*])?;
                        $( let $member = perennial_core_model::wire::read::read_member::<$wire>(
                            from,
                            stringify!($member),
                            $field,
                        )?; )*
                        Ok($make)
                    } )+
                    _ => Err(kind.shape(perennial_core_model::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }
    };
}

/// A count that the core holds as a `u32`.
pub type UnsignedCount = Int<0, UNSIGNED_COUNT_MAXIMUM>;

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

/// The text `text` cut to at most `MAX` bytes on a character boundary: a cut
/// text ends with the truncation mark. Pure.
pub fn cut_text<const MAX: usize>(text: &str) -> Text<MAX> {
    Text(cut_text_to_bytes(text, MAX))
}

/// The request of a call that takes no argument: the empty record `{}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoArguments {}

perennial_core_model::wire_request!(NoArguments {});

pub(crate) use request_union;
