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
                let _ = &out;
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

/// An answer record with its writer (as [`wire_answer!`]) and its reader. The
/// reader reads each member as its wire type and builds the answer with
/// `reads`, an expression over the members, which are in scope under their
/// names. One list of members states the writer and the reader, so they
/// cannot differ.
#[macro_export]
macro_rules! wire_answer_rw {
    ($ty:ty { $( $member:ident : $wire:ty = |$answer:ident| $get:expr ),* $(,)? } reads $build:expr) => {
        $crate::wire_answer!($ty { $( $member : $wire = |$answer| $get ),* });

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                from.only_members(&[ $( stringify!($member) ),* ])?;
                $(
                    let $member: $wire = $crate::operations::wire::read::read_answer_member::<$wire>(
                        from,
                        stringify!($member),
                    )?;
                )*
                Ok($build)
            }
        }
    };
}

/// A tagged answer with its writer (as [`wire_union!`]) and its reader. After
/// each variant, `=> build` is an expression over the members of the variant,
/// which are in scope under their names. One list of variants states the
/// writer and the reader.
#[macro_export]
macro_rules! wire_union_rw {
    ($ty:ty, $tag:literal, { $( $pattern:pat => $variant:literal { $( $member:ident : $wire:ty = $get:expr ),* $(,)? } => $build:expr ),+ $(,)? }) => {
        $crate::wire_union!($ty, $tag, {
            $( $pattern => $variant { $( $member : $wire = $get ),* } ),+
        });

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                let kind = from.member($tag)?;
                match kind.text()? {
                    $(
                        $variant => {
                            from.only_members(&[ $tag $( , stringify!($member) )* ])?;
                            $(
                                let $member: $wire =
                                    $crate::operations::wire::read::read_answer_member::<$wire>(
                                        from,
                                        stringify!($member),
                                    )?;
                            )*
                            Ok($build)
                        }
                    )+
                    _ => Err(kind.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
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

/// A core type that crosses the wire as its public form `$public`: the shape
/// and the writer are those of `$public`, which is built from the core type by
/// `From<&$ty>`. One list of members states both forms.
#[macro_export]
macro_rules! wire_through {
    ($ty:ty => $public:ty) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                <$public as $crate::operations::wire::shape::WireShape>::SHAPE;
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                $crate::operations::wire::write::WriteWire::write(
                    &<$public as ::std::convert::From<&$ty>>::from(self),
                    out,
                )
            }
        }
    };
}

/// A closed enum whose variants carry no data: a tagged union whose variants
/// have no members. States the shape and the writer once.
#[macro_export]
macro_rules! unit_union {
    ($ty:ty, { $( $variant:path => $tag:literal ),+ $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Tagged {
                    tag: "kind",
                    variants: &[
                        $( $crate::operations::wire::shape::WireVariant {
                            tag: $tag,
                            fields: &[],
                        } ),+
                    ],
                };
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let tag = match self {
                    $( $variant => $tag ),+
                };
                serde_json::json!({ "kind": tag })
            }
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                from.only_members(&["kind"])?;
                let kind = from.member("kind")?;
                match kind.text()? {
                    $( $tag => Ok($variant), )+
                    _ => Err(kind.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }
    };
}

/// States a catalog enum with `ALL` and a `const fn as_str` as a closed
/// choice of its texts: the texts and their count come from the catalog, so
/// they cannot drift from it.
#[macro_export]
macro_rules! wire_catalog_choice {
    ($ty:ty, $texts:ident) => {
        const $texts: [&str; <$ty>::ALL.len()] = {
            let mut texts = [""; <$ty>::ALL.len()];
            let mut index = 0;
            while index < texts.len() {
                texts[index] = <$ty>::ALL[index].as_str();
                index += 1;
            }
            texts
        };

        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Choice(&$texts);
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                let text = from.text()?;
                <$ty>::ALL
                    .iter()
                    .copied()
                    .find(|code| code.as_str() == text)
                    .ok_or_else(|| {
                        from.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)
                    })
            }
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                serde_json::Value::String(self.as_str().to_owned())
            }
        }
    };
}

/// A wire choice over a closed enum of the core: one text per variant, the
/// write and the read from one list.
#[macro_export]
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

/// A wire choice over a code of the catalog: its texts are the catalog's own
/// (`as_str`, `from_str_code`, `ALL`).
#[macro_export]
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
