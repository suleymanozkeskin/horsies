//! How types of this layer stand on the wire.

use perennial_core_model::wire::shape::{WireField, WireShape};

/// A member `name` of the wire type `T`.
pub(crate) const fn member<T: WireShape>(name: &'static str) -> WireField {
    WireField {
        name,
        ty: T::SHAPE,
        presence: T::PRESENCE,
    }
}
