//! The members of an input type, as `serde` reads them. `check` compares the key field of a run limit with them
//! (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`): the core reads the key of a scheduled run and of a graph node from this member of
//! the stored input.

use std::cell::Cell;
use std::fmt;

use serde::de::{DeserializeOwned, Deserializer, Visitor};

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

    #[test]
    fn a_type_that_holds_only_itself_ends_the_probe() {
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
