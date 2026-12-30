//! How types of this layer stand on the wire.

use crate::broker::ops::limits::{LimitRole, LimitStanding};
use crate::wire::forms::shared::INT8_MAXIMUM;
use crate::wire::scalars::Decimal;
use crate::{wire_choice, wire_union_rw};

wire_choice!(LimitRole {
    LimitRole::HoldsPlace => "HOLDS_PLACE",
    LimitRole::WaitsForPlace => "WAITS_FOR_PLACE",
});

wire_union_rw!(LimitStanding, "kind", {
    LimitStanding::HoldsPlace { place } => "holds_place" {
        place: Decimal<1, INT8_MAXIMUM> = Decimal(*place),
    } => LimitStanding::HoldsPlace { place: place.0 },
    LimitStanding::WaitsForPlace { arrival_seq } => "waits_for_place" {
        arrival_seq: Decimal<1, INT8_MAXIMUM> = Decimal(*arrival_seq),
    } => LimitStanding::WaitsForPlace { arrival_seq: arrival_seq.0 },
});
