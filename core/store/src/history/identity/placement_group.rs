//! The placement group of an id: one of 4,096 fixed groups, held in the 12 bits
//! behind the variant bits of an RFC 9562 id (bits 50 to 61, counted from the
//! low end).
//!
//! An id that Perennial mints once (a new root, a rerun, a held call, a command)
//! holds its group there, by one fixed rule for each kind:
//!
//! - a root with an idempotency key: the group of its key digest, read from the
//!   same 12 bits of the digest ([`PlacementGroup::of_key_digest`]);
//! - a rerun: the group of the run that it reruns ([`PlacementGroup::of_id`]);
//! - every other id: any group, drawn with the random bits of the id.
//!
//! Ids that the engine derives from a root (steps, child workflows, hook runs,
//! recorded commands) and the ids of schedule fires keep their form: the engine
//! computes them again from their inputs, so their bits never change for a tree
//! or a slot that exists.
//!
//! An id minted before the group field existed holds random bits there. It reads
//! as a valid group; nothing here tells the two kinds apart.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

/// The width of the group field. 4,096 groups: every id minted from this
/// release on holds its group in these bits, so the count can never change.
const GROUP_BITS: u32 = 12;

/// The place of the group field: right behind the two variant bits (bits 62 and
/// 63), so the 12-bit counter of a client id stays in front of it and keeps the
/// order of the ids of one process.
pub(crate) const GROUP_SHIFT: u32 = 50;

/// The bits of a group number.
const GROUP_NUMBER_MASK: u128 = (1 << GROUP_BITS) - 1;

/// The bits of an id below the group field: the random or hash bits that stay.
pub(crate) const BELOW_GROUP_MASK: u128 = (1 << GROUP_SHIFT) - 1;

/// The count of placement groups, 4,096.
pub const PLACEMENT_GROUP_COUNT: u16 = 1 << GROUP_BITS;

/// One of the 4,096 placement groups. Only an id and a key digest make one, so a
/// value is always in 0 to 4,095.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PlacementGroup(u16);

impl PlacementGroup {
    /// The group that `id` holds in bits 50 to 61. Every 128-bit value has bits
    /// there, so this is total. Pure.
    pub fn of_id(id: Uuid) -> Self {
        Self::of_bits(id.as_u128())
    }

    /// The group of an idempotency key: the same 12 bits of its 128-bit digest
    /// (`task_key_digest`, `workflow_key_digest`). The same key gives the same
    /// group in every process and every release. Pure.
    pub fn of_key_digest(digest: Uuid) -> Self {
        Self::of_bits(digest.as_u128())
    }

    /// The number of the group, 0 to 4,095. Pure.
    pub fn number(self) -> u16 {
        self.0
    }

    /// The group as the bits of an id: its number in bits 50 to 61. Pure.
    pub(crate) fn id_bits(self) -> u128 {
        u128::from(self.0) << GROUP_SHIFT
    }

    fn of_bits(bits: u128) -> Self {
        let number = (bits >> GROUP_SHIFT) & GROUP_NUMBER_MASK;
        match u16::try_from(number) {
            Ok(number) => Self(number),
            Err(_) => unreachable!("a 12-bit group number fits in 16 bits"),
        }
    }
}

/// Where a new id goes: any group, or the group that a rule gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdPlacement {
    /// No rule places the id: the random bits of the id draw its group, each of
    /// the 4,096 with the same chance.
    AnyGroup,
    /// A rule places the id in this group: the group of a key digest, or of the
    /// run that a rerun reruns.
    InGroup(PlacementGroup),
}

impl IdPlacement {
    /// The placement of a new root with the key digest `key_digest`: the group
    /// of the key, or any group for a root with no key. Pure.
    pub fn of_key(key_digest: Option<Uuid>) -> Self {
        match key_digest {
            Some(digest) => Self::InGroup(PlacementGroup::of_key_digest(digest)),
            None => Self::AnyGroup,
        }
    }

    /// The placement of a rerun of `source`: the group of its source, so each
    /// rerun of a chain that began with this rule is in the group of the chain's
    /// first run. Pure.
    pub fn of_rerun_source(source: Uuid) -> Self {
        Self::InGroup(PlacementGroup::of_id(source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id_with_group_number(number: u16) -> Uuid {
        Uuid::from_u128(u128::from(number) << GROUP_SHIFT)
    }

    #[test]
    fn each_group_number_reads_back_from_bits_50_to_61() {
        for number in 0..PLACEMENT_GROUP_COUNT {
            let id = id_with_group_number(number);
            assert_eq!(PlacementGroup::of_id(id).number(), number);
            assert_eq!(PlacementGroup::of_id(id).id_bits(), id.as_u128());
        }
    }

    #[test]
    fn the_bits_around_the_field_do_not_reach_the_group() {
        let below = Uuid::from_u128(BELOW_GROUP_MASK);
        let above = Uuid::from_u128(!((GROUP_NUMBER_MASK << GROUP_SHIFT) | BELOW_GROUP_MASK));
        assert_eq!(PlacementGroup::of_id(below).number(), 0);
        assert_eq!(PlacementGroup::of_id(above).number(), 0);
        let all = Uuid::from_u128(u128::MAX);
        assert_eq!(
            PlacementGroup::of_id(all).number(),
            PLACEMENT_GROUP_COUNT - 1
        );
    }

    #[test]
    fn a_key_digest_and_an_id_with_the_same_bits_have_the_same_group() {
        let bits = Uuid::from_u128(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
        assert_eq!(
            PlacementGroup::of_key_digest(bits),
            PlacementGroup::of_id(bits)
        );
        assert_eq!(
            IdPlacement::of_key(Some(bits)),
            IdPlacement::InGroup(PlacementGroup::of_id(bits))
        );
        assert_eq!(IdPlacement::of_key(None), IdPlacement::AnyGroup);
        assert_eq!(
            IdPlacement::of_rerun_source(bits),
            IdPlacement::InGroup(PlacementGroup::of_id(bits))
        );
    }
}
