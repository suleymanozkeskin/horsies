//! The one mask of a connection text, for `Debug` forms, errors and logs.

/// What stands in the place of a hidden part.
const MASK: &str = "***";

/// The connection parameters whose name and value a masked text shows. `password` is not one of
/// them, and every other name is hidden with its value: after a password that holds an
/// unencoded `&` or a space, the next name can be a part of that password.
pub const SHOWN_PARAMETERS: &[&str] = &[
    "host",
    "port",
    "user",
    "dbname",
    "application_name",
    "options",
    "connect_timeout",
    "sslmode",
    "sslrootcert",
    "sslcert",
    "sslkey",
    "sslnegotiation",
    "channel_binding",
    "target_session_attrs",
    "load_balance_hosts",
];

/// `text` with its password hidden. Pure, and it never fails: the text can be one that no parser
/// accepts.
///
/// It knows the forms that PostgreSQL reads: a URL with the password in the user info or in the
/// query, and a string of `key=value` pairs. It keeps the scheme, the user, the host, the
/// database and [`SHOWN_PARAMETERS`].
///
/// A text that can be read in two ways shows the shorter part. So a password that holds an
/// unencoded `@`, `/`, `?`, `&` or `:` is hidden as a whole. A text of no known form that holds a
/// mark of a URL or of a pair is hidden as a whole too. The limit: `postgresql://u:12/34` with no
/// `@` is a URL of the host `u`, the port 12 and the database `34`, and it is shown.
pub fn mask_database_url(text: &str) -> String {
    match text.split_once("://") {
        Some((scheme, rest)) if is_scheme(scheme) => format!("{scheme}://{}", masked_url(rest)),
        Some(_) | None => match masked_pairs(text) {
            Some(masked) => masked,
            None if text.contains(['@', ':', '=', '/', '\'', '?']) => MASK.to_owned(),
            None => text.to_owned(),
        },
    }
}

/// Whether `text` can be the scheme of a URL, by its characters. Pure.
pub fn is_scheme(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "+-.".contains(character))
}

/// The masked text after `://`. Pure.
fn masked_url(rest: &str) -> String {
    let (body, query) = match rest.split_once('?') {
        Some((body, query)) => (body, Some(query)),
        None => (rest, None),
    };
    let query = match query.map(masked_query) {
        None => String::new(),
        Some(Some(masked)) => format!("?{masked}"),
        // The `?` can stand inside the password, or a part of it can stand in the query.
        Some(None) => return shown_before_a_password(rest),
    };
    match body.rsplit_once('@') {
        Some((user_info, place)) => match user_info.split_once(':') {
            Some((user, _password)) => format!("{user}:{MASK}@{place}{query}"),
            None => format!("{body}{query}"),
        },
        None if ports_are_numbers(body) => format!("{body}{query}"),
        // The host is missing, so the password stands in the place of the port.
        None => shown_before_a_password(rest),
    }
}

/// The part of the text after `://` that stands before every place of a password. Pure.
fn shown_before_a_password(rest: &str) -> String {
    match rest.find([':', '?']) {
        Some(at) => format!("{}{MASK}", &rest[..=at]),
        None => MASK.to_owned(),
    }
}

/// Whether each host of the authority of `body`, which has no user info, has a number or
/// nothing as its port. Pure.
fn ports_are_numbers(body: &str) -> bool {
    let authority = body
        .split_once('/')
        .map_or(body, |(authority, _path)| authority);
    authority.split(',').all(|host| {
        // The colons inside the brackets are of an IPv6 address.
        let after_address = host
            .rsplit_once(']')
            .map_or(host, |(_address, after)| after);
        after_address
            .split_once(':')
            .is_none_or(|(_name, port)| port.bytes().all(|byte| byte.is_ascii_digit()))
    })
}

/// The query of a URL with its password hidden. `None`: a piece is no `name=value` of a known
/// parameter. Pure.
fn masked_query(query: &str) -> Option<String> {
    let mut masked = String::with_capacity(query.len());
    for piece in query.split('&') {
        if !masked.is_empty() {
            masked.push('&');
        }
        match piece.split_once('=') {
            Some(("password", _value)) => {
                masked.push_str("password=");
                masked.push_str(MASK);
            }
            Some((name, _value)) if SHOWN_PARAMETERS.contains(&name) => masked.push_str(piece),
            None if piece.is_empty() => {}
            Some(_) | None => return None,
        }
    }
    Some(masked)
}

/// A string of `key=value` pairs with its password hidden, one space between two pairs. `None`:
/// `text` is no such string. Pure.
fn masked_pairs(text: &str) -> Option<String> {
    let mut masked = String::with_capacity(text.len());
    let mut rest = text.trim();
    while !rest.is_empty() {
        let (name, after_name) = rest.split_once('=')?;
        let name = name.trim_end();
        if name.is_empty() || name.contains(char::is_whitespace) {
            return None;
        }
        let (value, after_value) = split_pair_value(after_name.trim_start())?;
        if !masked.is_empty() {
            masked.push(' ');
        }
        match name {
            // PostgreSQL reads a `dbname` that is a connection text itself.
            "dbname" if value.contains(['=', ':']) => {
                masked.push_str("dbname=");
                masked.push_str(MASK);
            }
            "password" => {
                masked.push_str("password=");
                masked.push_str(MASK);
            }
            _ if SHOWN_PARAMETERS.contains(&name) => {
                masked.push_str(name);
                masked.push('=');
                masked.push_str(value);
            }
            _ => masked.push_str(MASK),
        }
        rest = after_value.trim_start();
    }
    (!masked.is_empty()).then_some(masked)
}

/// The value at the start of `text`, as it is written, and the text after it. A value in single
/// quotes ends at its closing quote, another one at a space. A backslash takes the character
/// after it along. `None`: the closing quote is missing. Pure.
fn split_pair_value(text: &str) -> Option<(&str, &str)> {
    let is_quoted = text.starts_with('\'');
    let mut characters = text.char_indices().skip(usize::from(is_quoted));
    while let Some((at, character)) = characters.next() {
        match character {
            '\\' => {
                let _taken_along = characters.next();
            }
            '\'' if is_quoted => return Some(text.split_at(at + 1)),
            _ if !is_quoted && character.is_whitespace() => return Some(text.split_at(at)),
            _ => {}
        }
    }
    (!is_quoted).then_some((text, ""))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each text, and what the mask gives. No password holds a word that stands elsewhere.
    fn assert_masked(cases: &[(&str, &str)]) {
        for (text, masked) in cases {
            assert_eq!(mask_database_url(text), *masked, "{text}");
        }
    }

    #[test]
    fn a_password_in_the_user_info_is_hidden_whatever_it_holds() {
        assert_masked(&[
            (
                "postgresql://u:secret@h:5432/d",
                "postgresql://u:***@h:5432/d",
            ),
            ("postgres://u:p%40ss@h/d", "postgres://u:***@h/d"),
            ("postgresql://u:@h/d", "postgresql://u:***@h/d"),
            ("postgresql://u:p@ss@h/d", "postgresql://u:***@h/d"),
            (
                "postgresql://u:p@ss:w0rd@h:5432/d",
                "postgresql://u:***@h:5432/d",
            ),
            ("postgresql://u:12/34@h/d", "postgresql://u:***@h/d"),
            (
                "postgresql://u:p/@ss@h/d?sslmode=require",
                "postgresql://u:***@h/d?sslmode=require",
            ),
            ("postgresql://u:p?ss@h/d", "postgresql://u:***"),
            (
                "postgresql://u:p@a?ss@h/d?sslmode=require",
                "postgresql://u:***",
            ),
            ("postgresql://u:secret", "postgresql://u:***"),
            ("postgresql://u:sec/ret", "postgresql://u:***"),
        ]);
    }

    #[test]
    fn a_password_in_the_query_is_hidden_whatever_it_holds() {
        assert_masked(&[
            (
                "postgres://h/d?user=u&password=secret&application_name=a",
                "postgres://h/d?user=u&password=***&application_name=a",
            ),
            (
                "postgresql://h:5432/d?password=p@ss",
                "postgresql://h:5432/d?password=***",
            ),
            (
                "postgresql://u:one@h/d?password=two",
                "postgresql://u:***@h/d?password=***",
            ),
            ("postgresql://h/d?password=p&ss", "postgresql://h/d?***"),
            ("postgresql://h/d?password=p&s=s", "postgresql://h/d?***"),
            ("postgresql://h/d?pass%77ord=secret", "postgresql://h/d?***"),
            (
                "postgresql://h/d?sslpassword=secret",
                "postgresql://h/d?***",
            ),
        ]);
    }

    #[test]
    fn a_password_in_a_string_of_pairs_is_hidden_whatever_it_holds() {
        assert_masked(&[
            (
                "host=h user=u password=secret dbname=d",
                "host=h user=u password=*** dbname=d",
            ),
            ("password = secret host = h", "password=*** host=h"),
            (r"password='s e\'c' host=h", "password=*** host=h"),
            (r"password=s\ ec host=h", "password=*** host=h"),
            ("host=h password=a://b@c", "host=h password=***"),
            ("host=h password=two words", "***"),
            ("host=h password=two words=x", "host=h password=*** ***"),
            ("host=h password='open", "***"),
            ("host=h sslpassword=secret", "host=h ***"),
            ("dbname=postgresql://u:secret@h/d", "dbname=***"),
        ]);
    }

    /// Each pair of the characters that part a connection text stands in the password, in each
    /// place of a password: no piece of the password is shown.
    #[test]
    fn no_piece_of_a_password_with_two_marks_is_shown_in_any_form() {
        let marks = [
            '@', '/', '?', '&', ':', '=', '#', ',', '[', ']', '%', ' ', '\'', '\\',
        ];
        for first in marks {
            for second in marks {
                let password = format!("ONE{first}TWO{second}SIX");
                let quoted = password.replace('\\', r"\\").replace('\'', r"\'");
                for text in [
                    format!("postgresql://u:{password}@h:5432/d"),
                    format!("postgresql://u:{password}@h/d?sslmode=require"),
                    format!("postgresql://h/d?password={password}"),
                    format!("postgresql://h:5432/d?user=u&password={password}&sslmode=require"),
                    format!("host=h password={password}"),
                    format!("password='{quoted}' host=h"),
                    format!("u:{password}@h/d"),
                ] {
                    let masked = mask_database_url(&text);
                    for piece in ["ONE", "TWO", "SIX"] {
                        assert!(!masked.contains(piece), "{text} gives {masked}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_text_with_no_password_stays_as_it_is() {
        for text in [
            "postgresql://localhost/db",
            "postgresql://u@h:5432/d",
            "postgresql://[::1]:5432/d",
            "postgresql://a:5432,b:5433/d?target_session_attrs=primary",
            "postgresql:///d?host=/var/run/postgresql",
            "postgresql://h/d?user=me@server",
            "host=h port=5432 dbname=d",
            "not-a-url",
            "not a url",
            "",
        ] {
            assert_eq!(mask_database_url(text), text);
        }
    }

    #[test]
    fn a_text_of_no_known_form_is_hidden() {
        for text in [
            "u:secret@h/d",
            " postgresql://u:secret@h/d",
            "u:p://x@h",
            "=secret",
        ] {
            assert_eq!(mask_database_url(text), MASK, "{text}");
        }
    }
}
