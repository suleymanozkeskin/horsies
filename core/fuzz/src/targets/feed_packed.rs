//! `decode_group`: no panic on arbitrary event count and bytes; an accepted
//! group returns exactly `event_count` events.

use perennial_core_store::feed::packed::decode_group;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "feed_packed",
    check,
    tokens: &[],
};

fn check(data: &[u8]) -> Outcome {
    let Some((prefix, bytes)) = data.split_at_checked(2) else {
        return Outcome::Refused(0);
    };
    let event_count = i16::from_be_bytes([prefix[0], prefix[1]]);
    match decode_group(bytes, event_count) {
        Err(_) => Outcome::Refused(1),
        Ok(events) => {
            if events.len() != usize::try_from(event_count).unwrap_or(usize::MAX) {
                panic!(
                    "feed_packed: accepted event_count={event_count} but returned {} events",
                    events.len()
                );
            }
            Outcome::Accepted(0)
        }
    }
}
