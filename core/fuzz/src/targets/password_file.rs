//! `parse_password_file`: no panic on any text, with entries or a typed
//! refusal.

use perennial_core_db::db::parse_password_file;

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "password_file",
    check,
    tokens: &[
        b"*:*:*:*:*",
        b"localhost:5432:db:user:secret\n",
        b"host:5432:database:user:password",
        b"#comment\n",
        b"\n\n",
        b"\\:",
        b"\\\\",
        b"\\",
        b":",
        b"*",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    match parse_password_file(text) {
        Ok(_) => Outcome::Accepted(0),
        Err(_) => Outcome::Refused(1),
    }
}
