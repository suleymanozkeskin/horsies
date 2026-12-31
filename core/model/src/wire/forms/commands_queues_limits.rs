//! How types of this layer stand on the wire.

use crate::core::declarations::RunLimitWhenFull;
use crate::wire_choice;

wire_choice!(RunLimitWhenFull {
    RunLimitWhenFull::Wait => "WAIT",
    RunLimitWhenFull::Refuse => "REFUSE",
});
