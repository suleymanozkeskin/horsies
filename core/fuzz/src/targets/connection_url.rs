//! `parse_connection_url`: no panic, and the masked text never holds the
//! password.

use perennial_core_db::db::{parse_connection_url, ConnectionEnvironment, UrlPassword};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "connection_url",
    check,
    tokens: &[
        b"postgresql://",
        b"postgres://",
        b"user:secret@host:5432/db",
        b"postgresql://u:p@h/d?sslmode=disable",
        b"?password=",
        b"&password=",
        b"&host=",
        b"&port=",
        b"&connect_timeout=",
        b"&target_session_attrs=read-write",
        b"&channel_binding=require",
        b"&load_balance_hosts=random",
        b"%2F",
        b"%3A",
        b"%40",
        b"%FF",
        b"[::1]",
        b"host=%2Ftmp",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    let environment = ConnectionEnvironment::isolated();
    match parse_connection_url(text, &environment) {
        Err(_) => Outcome::Refused(1),
        Ok(settings) => {
            if let UrlPassword::Given(password) = settings.password() {
                check_masked(settings.masked_url().as_str(), password.as_bytes());
            }
            Outcome::Accepted(0)
        }
    }
}

fn check_masked(masked: &str, password: &[u8]) {
    if password.is_empty() {
        return;
    }
    let Some((_scheme, rest)) = masked.split_once("://") else {
        return;
    };
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    if let Some((userinfo, _host)) = authority.split_once('@') {
        if let Some((_user, masked_password)) = userinfo.split_once(':') {
            if masked_password != "***" {
                panic!("connection_url: the masked user info does not mask the password");
            }
        }
    }
    if let Some((_path, query)) = remainder.split_once('?') {
        for piece in query.split('&') {
            let Some((name, value)) = piece.split_once('=') else {
                continue;
            };
            if name == "password" && value != "***" {
                panic!("connection_url: the masked query does not mask the password");
            }
        }
    }
}
