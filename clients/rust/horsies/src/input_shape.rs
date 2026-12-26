//! The members of an input type, as `serde` reads them. `check` compares the key field of a run limit with them
//! (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`): the core reads the key of a scheduled run and of a graph node from this member of
//! the stored input. It also reads the kind of that member (`RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`): a key is a text or
//! an integer.

use std::cell::Cell;
use std::fmt;

use serde::de::value::StrDeserializer;
use serde::de::{
    DeserializeOwned, DeserializeSeed, Deserializer, IntoDeserializer, MapAccess, Visitor,
};

/// The most wrappers around one input type that the probe goes into: an `Option`, or a struct with one unnamed member.
/// Engine tuning: a program writes a few. The bound ends the probe of a struct that holds only itself; a type with more
/// wrappers is `InputShape::NotListed`, so `check` says nothing about its key.
const WRAPPER_LAYERS_MAXIMUM: u8 = 100;

/// The members that the JSON of an input type has at its top level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InputShape {
    /// The names that the type reads, with the `alias` names of a member. Empty: the JSON is no object, or an object
    /// with no member.
    Members(&'static [&'static str]),
    /// The type names no closed list: a map, an enum, a struct with a flattened member, a `Deserialize` that reads any
    /// JSON.
    NotListed,
}

impl InputShape {
    /// The shape of `In`. Runs the `Deserialize` of `In` on a deserializer that has no value, and keeps what it asks for.
    pub(crate) fn of<In: DeserializeOwned>() -> InputShape {
        let found = Cell::new(InputShape::NotListed);
        let _no_value = <In as serde::Deserialize<'_>>::deserialize(ShapeProbe {
            found: &found,
            layers_left: WRAPPER_LAYERS_MAXIMUM,
        });
        found.get()
    }

    /// Why `field` is no member of the input, with the members that it has. `None`: it is one, or the type names no
    /// closed list. Pure.
    pub(crate) fn lacks(self, field: &str) -> Option<String> {
        let InputShape::Members(members) = self else {
            return None;
        };
        if members.contains(&field) {
            return None;
        }
        Some(match members {
            [] => "it has no fields".to_owned(),
            members => format!("it has {}", members.join(", ")),
        })
    }
}

/// What the JSON of one member of an input is, as far as its type tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemberKind {
    /// A text or an integer: a run limit key.
    TextOrInteger,
    /// The member can be `null`.
    Optional,
    /// A value of another kind, with its name.
    Other(&'static str),
    /// The type does not tell (an enum, a `Deserialize` that reads any JSON), or the input has no such member.
    NotKnown,
}

impl MemberKind {
    /// The kind of the top-level member `member` of `In`. Runs the `Deserialize` of `In` on a deserializer that has this
    /// member and no value for it, and keeps what the type of the member asks for.
    pub(crate) fn of<In: DeserializeOwned>(member: &str) -> MemberKind {
        let found = Cell::new(MemberKind::NotKnown);
        let _no_value = <In as serde::Deserialize<'_>>::deserialize(MemberProbe {
            found: &found,
            member,
            layers_left: WRAPPER_LAYERS_MAXIMUM,
        });
        found.get()
    }

    /// Why a member of this kind gives no run limit key. `None`: it gives one, or the type does not tell. Pure.
    pub(crate) fn gives_no_key(self) -> Option<String> {
        match self {
            MemberKind::TextOrInteger | MemberKind::NotKnown => None,
            MemberKind::Optional => Some("it is optional".to_owned()),
            MemberKind::Other(kind) => Some(format!("its value is {kind}")),
        }
    }
}

/// The end of a probe: the deserializer has no value.
#[derive(Debug)]
struct ProbeEnded;

impl fmt::Display for ProbeEnded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the probe of an input type has no value")
    }
}

impl std::error::Error for ProbeEnded {}

impl serde::de::Error for ProbeEnded {
    fn custom<T: fmt::Display>(_message: T) -> ProbeEnded {
        ProbeEnded
    }
}

/// A deserializer with no value: it keeps the shape that the type asks for.
struct ShapeProbe<'a> {
    found: &'a Cell<InputShape>,
    layers_left: u8,
}

impl<'a> ShapeProbe<'a> {
    /// Keeps `shape` and ends the probe.
    fn ended_with<T>(self, shape: InputShape) -> Result<T, ProbeEnded> {
        self.found.set(shape);
        Err(ProbeEnded)
    }

    /// The probe of the type inside a wrapper: the JSON of the wrapper is the JSON of that type.
    fn inside_a_wrapper(self) -> Result<ShapeProbe<'a>, ProbeEnded> {
        match self.layers_left.checked_sub(1) {
            Some(layers_left) => Ok(ShapeProbe {
                found: self.found,
                layers_left,
            }),
            None => Err(ProbeEnded),
        }
    }
}

/// The methods that a type calls whose JSON is no object: it has no member.
macro_rules! reads_no_object {
    ($($method:ident($($extra:ident: $extra_type:ty),*);)*) => {$(
        fn $method<V: Visitor<'de>>(
            self,
            $($extra: $extra_type,)*
            _visitor: V,
        ) -> Result<V::Value, ProbeEnded> {
            self.ended_with(InputShape::Members(&[]))
        }
    )*};
}

impl<'de> Deserializer<'de> for ShapeProbe<'_> {
    type Error = ProbeEnded;

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, ProbeEnded> {
        self.ended_with(InputShape::Members(fields))
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ProbeEnded> {
        visitor.visit_newtype_struct(self.inside_a_wrapper()?)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ProbeEnded> {
        visitor.visit_some(self.inside_a_wrapper()?)
    }

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, ProbeEnded> {
        self.ended_with(InputShape::NotListed)
    }

    serde::forward_to_deserialize_any! { map enum identifier ignored_any }

    reads_no_object! {
        deserialize_bool();
        deserialize_i8();
        deserialize_i16();
        deserialize_i32();
        deserialize_i64();
        deserialize_i128();
        deserialize_u8();
        deserialize_u16();
        deserialize_u32();
        deserialize_u64();
        deserialize_u128();
        deserialize_f32();
        deserialize_f64();
        deserialize_char();
        deserialize_str();
        deserialize_string();
        deserialize_bytes();
        deserialize_byte_buf();
        deserialize_unit();
        deserialize_unit_struct(_name: &'static str);
        deserialize_seq();
        deserialize_tuple(_len: usize);
        deserialize_tuple_struct(_name: &'static str, _len: usize);
    }
}

/// A deserializer of an input that has the one member `member`, whose value is a [`KindProbe`].
struct MemberProbe<'a> {
    found: &'a Cell<MemberKind>,
    member: &'a str,
    layers_left: u8,
}

impl MemberProbe<'_> {
    fn inside_a_wrapper(self) -> Result<Self, ProbeEnded> {
        match self.layers_left.checked_sub(1) {
            Some(layers_left) => Ok(MemberProbe {
                layers_left,
                ..self
            }),
            None => Err(ProbeEnded),
        }
    }
}

impl<'de> Deserializer<'de> for MemberProbe<'_> {
    type Error = ProbeEnded;

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ProbeEnded> {
        visitor.visit_map(self)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ProbeEnded> {
        visitor.visit_newtype_struct(self.inside_a_wrapper()?)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ProbeEnded> {
        visitor.visit_some(self.inside_a_wrapper()?)
    }

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, ProbeEnded> {
        Err(ProbeEnded)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf unit unit_struct seq tuple
        tuple_struct map enum identifier ignored_any
    }
}

impl<'de> MapAccess<'de> for MemberProbe<'_> {
    type Error = ProbeEnded;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, ProbeEnded> {
        let name: StrDeserializer<'_, ProbeEnded> = self.member.into_deserializer();
        seed.deserialize(name).map(Some)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<S::Value, ProbeEnded> {
        seed.deserialize(KindProbe {
            found: self.found,
            layers_left: self.layers_left,
        })
    }
}

/// A deserializer with no value: it keeps the kind that the type of a member asks for.
struct KindProbe<'a> {
    found: &'a Cell<MemberKind>,
    layers_left: u8,
}

/// The methods of [`KindProbe`] that end the probe with a kind.
macro_rules! asks_for {
    ($($method:ident($($extra:ident: $extra_type:ty),*) => $kind:expr;)*) => {$(
        fn $method<V: Visitor<'de>>(
            self,
            $($extra: $extra_type,)*
            _visitor: V,
        ) -> Result<V::Value, ProbeEnded> {
            self.found.set($kind);
            Err(ProbeEnded)
        }
    )*};
}

impl<'de> Deserializer<'de> for KindProbe<'_> {
    type Error = ProbeEnded;

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ProbeEnded> {
        match self.layers_left.checked_sub(1) {
            Some(layers_left) => visitor.visit_newtype_struct(KindProbe {
                found: self.found,
                layers_left,
            }),
            None => Err(ProbeEnded),
        }
    }

    asks_for! {
        deserialize_str() => MemberKind::TextOrInteger;
        deserialize_string() => MemberKind::TextOrInteger;
        deserialize_char() => MemberKind::TextOrInteger;
        deserialize_i8() => MemberKind::TextOrInteger;
        deserialize_i16() => MemberKind::TextOrInteger;
        deserialize_i32() => MemberKind::TextOrInteger;
        deserialize_i64() => MemberKind::TextOrInteger;
        deserialize_i128() => MemberKind::TextOrInteger;
        deserialize_u8() => MemberKind::TextOrInteger;
        deserialize_u16() => MemberKind::TextOrInteger;
        deserialize_u32() => MemberKind::TextOrInteger;
        deserialize_u64() => MemberKind::TextOrInteger;
        deserialize_u128() => MemberKind::TextOrInteger;
        deserialize_option() => MemberKind::Optional;
        deserialize_bool() => MemberKind::Other("a boolean");
        deserialize_f32() => MemberKind::Other("a number with a fraction");
        deserialize_f64() => MemberKind::Other("a number with a fraction");
        deserialize_unit() => MemberKind::Other("null");
        deserialize_unit_struct(_name: &'static str) => MemberKind::Other("null");
        deserialize_bytes() => MemberKind::Other("a list");
        deserialize_byte_buf() => MemberKind::Other("a list");
        deserialize_seq() => MemberKind::Other("a list");
        deserialize_tuple(_len: usize) => MemberKind::Other("a list");
        deserialize_tuple_struct(_name: &'static str, _len: usize) => MemberKind::Other("a list");
        deserialize_map() => MemberKind::Other("an object");
        deserialize_struct(_name: &'static str, _fields: &'static [&'static str]) => MemberKind::Other("an object");
        deserialize_enum(_name: &'static str, _variants: &'static [&'static str]) => MemberKind::NotKnown;
        deserialize_any() => MemberKind::NotKnown;
        deserialize_identifier() => MemberKind::NotKnown;
        deserialize_ignored_any() => MemberKind::NotKnown;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use serde::Deserialize;

    use super::*;

    #[derive(Deserialize)]
    struct Order {
        tenant: String,
        cents: i64,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Renamed {
        tenant_id: String,
        #[serde(rename = "sum")]
        cents: i64,
    }

    #[derive(Deserialize)]
    struct Wrapped(Order);

    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Transparent {
        order: Order,
    }

    #[derive(Deserialize)]
    struct Flattened {
        #[serde(flatten)]
        order: Order,
        note: String,
    }

    #[derive(Deserialize)]
    #[serde(tag = "kind")]
    enum Tagged {
        Card { tenant: String },
        Cash { cents: i64 },
    }

    /// A type that holds only itself: no value of it exists.
    #[derive(Deserialize)]
    struct HoldsItself(Box<HoldsItself>);

    const ORDER: InputShape = InputShape::Members(&["tenant", "cents"]);
    const NO_MEMBER: InputShape = InputShape::Members(&[]);

    #[test]
    fn a_struct_has_the_names_that_its_json_has() {
        assert_eq!(InputShape::of::<Order>(), ORDER);
        assert_eq!(
            InputShape::of::<Renamed>(),
            InputShape::Members(&["tenantId", "sum"])
        );
    }

    #[test]
    fn a_wrapper_has_the_members_of_the_type_inside_it() {
        assert_eq!(InputShape::of::<Wrapped>(), ORDER);
        assert_eq!(InputShape::of::<Transparent>(), ORDER);
        assert_eq!(InputShape::of::<Option<Box<Order>>>(), ORDER);
    }

    #[test]
    fn a_type_whose_json_is_no_object_has_no_member() {
        assert_eq!(InputShape::of::<()>(), NO_MEMBER);
        assert_eq!(InputShape::of::<i64>(), NO_MEMBER);
        assert_eq!(InputShape::of::<String>(), NO_MEMBER);
        assert_eq!(InputShape::of::<Vec<Order>>(), NO_MEMBER);
        assert_eq!(InputShape::of::<(Order, i64)>(), NO_MEMBER);
        assert_eq!(InputShape::of::<uuid::Uuid>(), NO_MEMBER);
        assert_eq!(InputShape::of::<chrono::DateTime<chrono::Utc>>(), NO_MEMBER);
    }

    #[test]
    fn a_type_whose_members_depend_on_the_value_is_not_listed() {
        assert_eq!(
            InputShape::of::<HashMap<String, i64>>(),
            InputShape::NotListed
        );
        assert_eq!(
            InputShape::of::<BTreeMap<String, Order>>(),
            InputShape::NotListed
        );
        assert_eq!(InputShape::of::<serde_json::Value>(), InputShape::NotListed);
        assert_eq!(InputShape::of::<Flattened>(), InputShape::NotListed);
        assert_eq!(InputShape::of::<Tagged>(), InputShape::NotListed);
        assert_eq!(
            InputShape::of::<crate::RunEndHookInput<Order, i64, crate::NoError>>(),
            InputShape::NotListed
        );
    }

    #[derive(Deserialize)]
    struct TenantId(String);

    #[derive(Deserialize)]
    struct Kinds {
        text: String,
        letter: char,
        whole: u64,
        id: uuid::Uuid,
        wrapped: TenantId,
        optional: Option<String>,
        fraction: f64,
        flag: bool,
        list: Vec<String>,
        object: Order,
        map: HashMap<String, i64>,
        tagged: Tagged,
        json: serde_json::Value,
    }

    #[test]
    fn a_member_that_is_a_text_or_an_integer_gives_a_key() {
        for member in ["text", "letter", "whole", "id", "wrapped"] {
            let kind = MemberKind::of::<Kinds>(member);
            assert_eq!(kind, MemberKind::TextOrInteger, "{member}");
            assert_eq!(kind.gives_no_key(), None);
        }
        assert_eq!(
            MemberKind::of::<Option<Box<Wrapped>>>("tenant"),
            MemberKind::TextOrInteger
        );
        assert_eq!(MemberKind::of::<Renamed>("sum"), MemberKind::TextOrInteger);
    }

    #[test]
    fn a_member_of_another_kind_gives_no_key() {
        let cases = [
            ("optional", "it is optional"),
            ("fraction", "its value is a number with a fraction"),
            ("flag", "its value is a boolean"),
            ("list", "its value is a list"),
            ("object", "its value is an object"),
            ("map", "its value is an object"),
        ];
        for (member, cause) in cases {
            assert_eq!(
                MemberKind::of::<Kinds>(member).gives_no_key().as_deref(),
                Some(cause),
                "{member}"
            );
        }
    }

    #[test]
    fn a_member_whose_type_does_not_tell_its_kind_is_not_judged() {
        for member in ["tagged", "json"] {
            let kind = MemberKind::of::<Kinds>(member);
            assert_eq!(kind, MemberKind::NotKnown, "{member}");
            assert_eq!(kind.gives_no_key(), None);
        }
        assert_eq!(
            MemberKind::of::<HashMap<String, i64>>("tenant"),
            MemberKind::NotKnown
        );
    }

    #[test]
    fn a_type_that_holds_only_itself_ends_the_probe() {
        assert_eq!(
            MemberKind::of::<HoldsItself>("tenant"),
            MemberKind::NotKnown
        );
        assert_eq!(InputShape::of::<HoldsItself>(), InputShape::NotListed);
    }

    #[test]
    fn a_field_that_is_no_member_is_named_with_the_members_that_the_input_has() {
        assert_eq!(ORDER.lacks("tenant"), None);
        assert_eq!(
            ORDER.lacks("tennant"),
            Some("it has tenant, cents".to_owned())
        );
        assert_eq!(
            NO_MEMBER.lacks("tenant"),
            Some("it has no fields".to_owned())
        );
        assert_eq!(InputShape::NotListed.lacks("tenant"), None);
    }
}
