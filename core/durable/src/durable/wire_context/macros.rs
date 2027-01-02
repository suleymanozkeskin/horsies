//! The macros that state a mirror type of the context wire once: its members,
//! its shape, its reader and its writer, so that the three cannot drift apart.
//!
//! - `context_record!`: a record with named members.
//! - `context_union!`: a tagged union; the tag member names the variant.
//! - `context_choice!`: one text of a closed set, mirroring a core enum of unit
//!   variants, with the conversions both ways.
//!
//! A mirror type crosses both ways: the answer that a host decodes is the same
//! shape as the request member that it sends back (a step handle, a received
//! signal).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// Reads one member of a call record as an argument of the call: with no
/// argument (a member that the engine writes), with `nested` (a record whose
/// members name their own arguments), or with the name of its [`CallField`].
///
/// [`CallField`]: perennial_core_model::refusal::CallField
macro_rules! read_call_member {
    ($from:expr, $wire:ty, $field:ident) => {
        $crate::durable::wire_context::scalars::read_argument::<$wire>(
            $from,
            stringify!($field),
            None,
        )
    };
    ($from:expr, $wire:ty, $field:ident, nested) => {
        $crate::durable::wire_context::scalars::read_nested_arguments::<$wire>(
            $from,
            stringify!($field),
        )
    };
    ($from:expr, $wire:ty, $field:ident, $argument:ident) => {
        $crate::durable::wire_context::scalars::read_argument::<$wire>(
            $from,
            stringify!($field),
            Some(perennial_core_model::refusal::CallField::$argument),
        )
    };
}

/// A record of named members. A member may state the argument of a call that
/// it holds with `=> Argument` (a variant of [`CallField`]) or `=> nested`.
///
/// [`CallField`]: perennial_core_model::refusal::CallField
macro_rules! context_record {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            $( $(#[$field_meta:meta])* $field:ident : $wire:ty $(=> $argument:ident)? ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name {
            $( $(#[$field_meta])* pub $field: $wire, )*
        }

        impl $name {
            /// The members of the record, in order.
            pub const FIELDS: &'static [perennial_core_model::wire::shape::WireField] = &[
                $( perennial_core_model::wire::shape::WireField {
                    name: stringify!($field),
                    ty: <$wire as perennial_core_model::wire::shape::WireShape>::SHAPE,
                    presence: <$wire as perennial_core_model::wire::shape::WireShape>::PRESENCE,
                }, )*
            ];

            /// The names of the members, in order.
            pub const NAMES: &'static [&'static str] = &[ $( stringify!($field), )* ];

            /// Reads the members of the record at `_from`. A member that the
            /// record does not have is not checked here.
            ///
            /// Errors: the failure of a member.
            pub fn read_members(
                _from: &perennial_core_model::wire::read::Reader<'_>,
            ) -> Result<Self, perennial_core_model::wire::read::ReadFailure> {
                Ok(Self {
                    $( $field: perennial_core_model::wire::read::read_plain_member::<$wire>(
                        _from,
                        stringify!($field),
                    )?, )*
                })
            }

            /// Writes the members of the record into `_members`; their bytes go
            /// to `_out`.
            pub fn write_members(
                &self,
                _out: &mut perennial_core_model::wire::write::WireOut,
                _members: &mut serde_json::Map<String, serde_json::Value>,
            ) {
                $( _members.insert(
                    stringify!($field).to_owned(),
                    perennial_core_model::wire::write::WriteWire::write(&self.$field, _out),
                ); )*
            }
        }

        impl $crate::durable::wire_context::scalars::ReadArguments for $name {
            const MEMBER_NAMES: &'static [&'static str] = Self::NAMES;

            fn read_arguments(
                _from: &perennial_core_model::wire::read::Reader<'_>,
            ) -> Result<Self, perennial_core_model::wire::read::ReadFailure> {
                Ok(Self {
                    $( $field: read_call_member!(_from, $wire, $field $(, $argument)?)?, )*
                })
            }
        }

        impl perennial_core_model::wire::shape::WireShape for $name {
            const SHAPE: perennial_core_model::wire::shape::WireType =
                perennial_core_model::wire::shape::WireType::Record(Self::FIELDS);
        }

        impl perennial_core_model::wire::read::ReadWire for $name {
            fn read(
                from: &perennial_core_model::wire::read::Reader<'_>,
            ) -> Result<Self, perennial_core_model::wire::read::ReadFailure> {
                from.only_members(Self::NAMES)?;
                Self::read_members(from)
            }
        }

        impl perennial_core_model::wire::write::WriteWire for $name {
            fn write(
                &self,
                out: &mut perennial_core_model::wire::write::WireOut,
            ) -> serde_json::Value {
                let mut members = serde_json::Map::new();
                self.write_members(out, &mut members);
                serde_json::Value::Object(members)
            }
        }
    };
}

/// A tagged union: `{"<tag>": "<variant>", ...members of the variant}`.
macro_rules! context_union {
    (
        $(#[$meta:meta])*
        pub enum $name:ident, tag $tag:literal {
            $(
                $(#[$variant_meta:meta])*
                $variant:ident = $text:literal { $( $field:ident : $wire:ty ),* $(,)? }
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq)]
        pub enum $name {
            $( $(#[$variant_meta])* $variant { $( $field: $wire ),* }, )+
        }

        impl perennial_core_model::wire::shape::WireShape for $name {
            const SHAPE: perennial_core_model::wire::shape::WireType =
                perennial_core_model::wire::shape::WireType::Tagged {
                    tag: $tag,
                    variants: &[
                        $( perennial_core_model::wire::shape::WireVariant {
                            tag: $text,
                            fields: &[
                                $( perennial_core_model::wire::shape::WireField {
                                    name: stringify!($field),
                                    ty: <$wire as perennial_core_model::wire::shape::WireShape>::SHAPE,
                                    presence: <$wire as perennial_core_model::wire::shape::WireShape>::PRESENCE,
                                }, )*
                            ],
                        }, )+
                    ],
                };
        }

        impl perennial_core_model::wire::read::ReadWire for $name {
            fn read(
                from: &perennial_core_model::wire::read::Reader<'_>,
            ) -> Result<Self, perennial_core_model::wire::read::ReadFailure> {
                let tag = from.member($tag)?;
                match tag.text()? {
                    $( $text => {
                        from.only_members(&[$tag, $( stringify!($field), )*])?;
                        Ok(Self::$variant {
                            $( $field: perennial_core_model::wire::read::read_plain_member::<$wire>(
                                from,
                                stringify!($field),
                            )?, )*
                        })
                    } )+
                    _ => Err(tag.shape(perennial_core_model::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }

        impl perennial_core_model::wire::write::WriteWire for $name {
            fn write(
                &self,
                _out: &mut perennial_core_model::wire::write::WireOut,
            ) -> serde_json::Value {
                let mut written = serde_json::Map::new();
                match self {
                    $( Self::$variant { $( $field, )* } => {
                        written.insert($tag.to_owned(), serde_json::Value::String($text.to_owned()));
                        $( written.insert(
                            stringify!($field).to_owned(),
                            perennial_core_model::wire::write::WriteWire::write($field, _out),
                        ); )*
                    } )+
                }
                serde_json::Value::Object(written)
            }
        }
    };
}

/// One text of a closed set that mirrors the core enum `$core` (unit
/// variants of the same names), with the conversions both ways.
macro_rules! context_choice {
    (
        $(#[$meta:meta])*
        pub enum $name:ident mirrors $core:ident {
            $( $variant:ident = $text:literal ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name {
            $( $variant, )+
        }

        impl $name {
            /// The texts of the choice, in the order of the variants.
            pub const TEXTS: &'static [&'static str] = &[ $( $text, )+ ];
        }

        impl From<$core> for $name {
            fn from(core: $core) -> Self {
                match core {
                    $( $core::$variant => Self::$variant, )+
                }
            }
        }

        impl From<$name> for $core {
            fn from(wire: $name) -> Self {
                match wire {
                    $( $name::$variant => $core::$variant, )+
                }
            }
        }

        impl perennial_core_model::wire::shape::WireShape for $name {
            const SHAPE: perennial_core_model::wire::shape::WireType =
                perennial_core_model::wire::shape::WireType::Choice(Self::TEXTS);
        }

        impl perennial_core_model::wire::read::ReadWire for $name {
            fn read(
                from: &perennial_core_model::wire::read::Reader<'_>,
            ) -> Result<Self, perennial_core_model::wire::read::ReadFailure> {
                match from.text()? {
                    $( $text => Ok(Self::$variant), )+
                    _ => Err(from.shape(perennial_core_model::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }

        impl perennial_core_model::wire::write::WriteWire for $name {
            fn write(
                &self,
                _out: &mut perennial_core_model::wire::write::WireOut,
            ) -> serde_json::Value {
                let text = match self {
                    $( Self::$variant => $text, )+
                };
                serde_json::Value::String(text.to_owned())
            }
        }
    };
}
