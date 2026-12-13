//! The macros that state a record once: its members, their wire types, its
//! reader or its writer, and its shape.
//!
//! - [`wire_request!`]: a request record. Each member names the argument of
//!   the call that a value refusal of the member points at.
//! - [`wire_answer!`]: an answer record. Each member is a getter over the
//!   answer.
//! - [`wire_union!`]: an answer that is one of several variants, with a tag.

/// A request record read from, and written as, the members of a JSON object.
/// The writer is the inverse of the reader: a member goes back through the
/// `From` conversion that the reader used (so a field of another type than
/// `$wire` needs `From<Field> for $wire`), and a member that is absent (an
/// optional member with no value) is not written.
///
/// ```ignore
/// wire_request!(ReadTaskInput { run: TaskRunId @ CallField::Run, expected: ExpectedDefinitionWire @ CallField::Task });
/// ```
/// The struct field must be of the type `$wire` or convert from it with `From`.
#[macro_export]
macro_rules! wire_request {
    ($ty:ty { $( $member:ident : $wire:ty => $field:expr ),* $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Record(&[
                    $( $crate::operations::wire::shape::WireField {
                        name: stringify!($member),
                        ty: <$wire as $crate::operations::wire::shape::WireShape>::SHAPE,
                        presence: <$wire as $crate::operations::wire::shape::WireShape>::PRESENCE,
                    } ),*
                ]);
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                from.only_members(&[ $( stringify!($member) ),* ])?;
                Ok(Self {
                    $( $member: $crate::operations::wire::read::read_member::<$wire>(
                        from,
                        stringify!($member),
                        $field,
                    )?.into() ),*
                })
            }
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                $crate::operations::wire::write::RecordOut::new(out)
                    $(
                        .member(
                            stringify!($member),
                            &::std::convert::Into::<$wire>::into(
                                ::std::clone::Clone::clone(&self.$member),
                            ),
                        )
                    )*
                    .finish()
            }
        }
    };
}

/// An answer record written as a JSON object. Each member is
/// `name: WireType = |answer| expression`; the expression is a value of the
/// wire type.
#[macro_export]
macro_rules! wire_answer {
    ($ty:ty { $( $member:ident : $wire:ty = |$answer:ident| $get:expr ),* $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Record(&[
                    $( $crate::operations::wire::shape::WireField {
                        name: stringify!($member),
                        ty: <$wire as $crate::operations::wire::shape::WireShape>::SHAPE,
                        presence: <$wire as $crate::operations::wire::shape::WireShape>::PRESENCE,
                    } ),*
                ]);
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let mut members = serde_json::Map::new();
                $(
                    {
                        let $answer: &$ty = self;
                        let value: $wire = $get;
                        members.insert(
                            stringify!($member).to_owned(),
                            $crate::operations::wire::write::WriteWire::write(&value, out),
                        );
                    }
                )*
                serde_json::Value::Object(members)
            }
        }
    };
}

/// An answer that is one of several variants. The first member of the JSON
/// object is the tag.
///
/// ```ignore
/// wire_union!(TaskWaitAnswer, "kind", {
///     TaskWaitAnswer::TimedOut => "timed_out" {},
///     TaskWaitAnswer::Ended { end } => "ended" { end: EndWire = EndWire::of(end) },
/// });
/// ```
#[macro_export]
macro_rules! wire_union {
    ($ty:ty, $tag:literal, { $( $pattern:pat => $variant:literal { $( $member:ident : $wire:ty = $get:expr ),* $(,)? } ),+ $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Tagged {
                    tag: $tag,
                    variants: &[
                        $( $crate::operations::wire::shape::WireVariant {
                            tag: $variant,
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

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let mut members = serde_json::Map::new();
                match self {
                    $(
                        $pattern => {
                            members.insert($tag.to_owned(), serde_json::Value::String($variant.to_owned()));
                            $(
                                {
                                    let value: $wire = $get;
                                    members.insert(
                                        stringify!($member).to_owned(),
                                        $crate::operations::wire::write::WriteWire::write(&value, out),
                                    );
                                }
                            )*
                        }
                    )+
                }
                serde_json::Value::Object(members)
            }
        }
    };
}

/// States the closed texts of an enum once: its shape (a choice), its reader
/// (an unknown text is a shape failure: a generated encoder writes only the
/// texts of the schema) and its writer. Each variant names its text; the
/// writer's `match` is exhaustive, so a new variant fails to compile until it
/// has a text.
#[macro_export]
macro_rules! wire_choice {
    ($ty:ty { $( $variant:path => $text:literal ),+ $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Choice(&[ $( $text ),+ ]);
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                match from.text()? {
                    $( $text => Ok($variant), )+
                    _ => Err(from.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let text = match *self {
                    $( $variant => $text, )+
                };
                serde_json::Value::String(text.to_owned())
            }
        }
    };
}
