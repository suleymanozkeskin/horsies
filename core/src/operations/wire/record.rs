//! The macros that state a record once: its members, their wire types, its
//! reader or its writer, and its shape.
//!
//! - [`wire_request!`]: a request record. Each member names the argument of
//!   the call that a value refusal of the member points at.
//! - [`wire_answer!`]: an answer record. Each member is a getter over the
//!   answer.
//! - [`wire_union!`]: an answer that is one of several variants, with a tag.

/// A request record read from the members of a JSON object.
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
