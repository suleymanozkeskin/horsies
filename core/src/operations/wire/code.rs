//! A stored enum on the wire: one text of a closed set.

use serde_json::Value;

use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};

/// A stored enum that crosses the wire as one text of a closed set.
pub trait WireCode: Copy + 'static {
    /// Every variant, in the order of [`WireCode::TEXTS`].
    const VARIANTS: &'static [Self];
    /// Every text of the set, in the order of the variants.
    const TEXTS: &'static [&'static str];
    /// The text of this variant.
    fn text(self) -> &'static str;
}

/// A stored enum on the wire: the text of its variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Code<T>(pub T);

impl<T: WireCode> WireShape for Code<T> {
    const SHAPE: WireType = WireType::Choice(T::TEXTS);
}

impl<T: WireCode> WriteWire for Code<T> {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.text().to_owned())
    }
}

impl<T: WireCode> ReadWire for Code<T> {
    /// The variant of the text. A text of no variant is a shape failure: the
    /// writer of an answer writes only the texts of the set.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        T::VARIANTS
            .iter()
            .copied()
            .find(|variant| variant.text() == text)
            .map(Code)
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
    }
}

/// States the text set of a stored enum from its variant list and its text
/// function (a `const fn` of the variant).
#[macro_export]
macro_rules! wire_code {
    ($ty:ty, $variants:expr, $text:path) => {
        impl $crate::operations::wire::code::WireCode for $ty {
            const VARIANTS: &'static [$ty] = &$variants;

            const TEXTS: &'static [&'static str] = {
                const VARIANT_TEXTS: [&str; $variants.len()] = {
                    let variants = $variants;
                    let mut texts = [""; $variants.len()];
                    let mut index = 0;
                    while index < texts.len() {
                        texts[index] = $text(variants[index]);
                        index += 1;
                    }
                    texts
                };
                &VARIANT_TEXTS
            };

            fn text(self) -> &'static str {
                $text(self)
            }
        }
    };
}
