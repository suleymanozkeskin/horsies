//! Stand-in for `chrono-tz` (no crates.io on this machine). The real `Tz` is an enum with one variant per IANA zone;
//! the stand-in keeps a few of them, and the `America` and `Europe` modules of the real crate for those zones.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(non_camel_case_types)]
pub enum Tz {
    UTC,
    Europe__Berlin,
    Europe__London,
    America__New_York,
    America__Los_Angeles,
}

#[allow(non_upper_case_globals, non_snake_case)]
pub mod America {
    pub const New_York: super::Tz = super::Tz::America__New_York;
    pub const Los_Angeles: super::Tz = super::Tz::America__Los_Angeles;
}

#[allow(non_upper_case_globals, non_snake_case)]
pub mod Europe {
    pub const Berlin: super::Tz = super::Tz::Europe__Berlin;
    pub const London: super::Tz = super::Tz::Europe__London;
}
