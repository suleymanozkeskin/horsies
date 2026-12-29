//! Stand-in for `uuid` (no crates.io on this machine): the `Uuid` value only. Only `cargo check` runs.

/// A 128-bit universally unique identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid {
    bytes: [u8; 16],
}

impl Uuid {
    pub const fn from_bytes(bytes: [u8; 16]) -> Uuid {
        Uuid { bytes }
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.bytes
    }
}

impl std::fmt::Display for Uuid {
    fn fmt(&self, _formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl serde::Serialize for Uuid {}
impl<'de> serde::Deserialize<'de> for Uuid {}
