//! The SQLSTATE of a database error.

/// Why a text is not a SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SqlStateCodeRefused {
    /// The text is not five bytes long.
    #[error("a SQLSTATE has {SQL_STATE_LENGTH} bytes; the text has {given_bytes}")]
    WrongLength { given_bytes: usize },
    /// The byte at `position` (from 0) is not an ASCII digit or an
    /// uppercase letter.
    #[error("byte {position} of a SQLSTATE must be an ASCII digit or an uppercase letter")]
    InvalidByte { position: usize },
}

/// The length of a SQLSTATE.
const SQL_STATE_LENGTH: usize = 5;

/// The length of a SQLSTATE class (its first characters).
const SQL_STATE_CLASS_LENGTH: usize = 2;

/// A five-character PostgreSQL SQLSTATE, such as `42P01`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlStateCode([u8; SQL_STATE_LENGTH]);

impl SqlStateCode {
    /// Parse `text`.
    ///
    /// Errors: [`SqlStateCodeRefused`] when `text` is not five ASCII digits
    /// or uppercase letters.
    pub fn parse(text: &str) -> Result<Self, SqlStateCodeRefused> {
        let bytes: [u8; SQL_STATE_LENGTH] =
            text.as_bytes()
                .try_into()
                .map_err(|_| SqlStateCodeRefused::WrongLength {
                    given_bytes: text.len(),
                })?;
        match bytes
            .iter()
            .position(|byte| !(byte.is_ascii_digit() || byte.is_ascii_uppercase()))
        {
            None => Ok(Self(bytes)),
            Some(position) => Err(SqlStateCodeRefused::InvalidByte { position }),
        }
    }

    /// The five characters.
    pub fn as_str(&self) -> &str {
        // Every byte is ASCII, checked by `parse`, the only constructor.
        std::str::from_utf8(&self.0).expect("a SqlStateCode holds ASCII bytes only")
    }

    /// The class: the first two characters (`40` is a serialization failure
    /// or a deadlock, `08` a connection failure).
    pub fn class(&self) -> &str {
        &self.as_str()[..SQL_STATE_CLASS_LENGTH]
    }
}

impl std::fmt::Display for SqlStateCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The stored form is the five characters.
impl serde::Serialize for SqlStateCode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for SqlStateCode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        Self::parse(&text).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A SQLSTATE is five digits or uppercase letters; anything else is
    /// refused, and the class is the first two characters.
    #[test]
    fn sql_state_parses_five_valid_characters_only() {
        let state = SqlStateCode::parse("40001").unwrap();
        assert_eq!((state.as_str(), state.class()), ("40001", "40"));
        for text in ["", "4000", "400011", "4000a", "40 01", "abcde", "400\u{e9}"] {
            assert!(SqlStateCode::parse(text).is_err(), "{text:?}");
        }
        // Four characters, five bytes: the length check passes, the byte check
        // refuses the first byte of the two-byte character.
        assert_eq!(
            SqlStateCode::parse("400\u{e9}"),
            Err(SqlStateCodeRefused::InvalidByte { position: 3 })
        );
        assert_eq!(
            SqlStateCode::parse("abcde"),
            Err(SqlStateCodeRefused::InvalidByte { position: 0 })
        );
        assert_eq!(
            SqlStateCode::parse("4000a"),
            Err(SqlStateCodeRefused::InvalidByte { position: 4 })
        );
    }
}

/// What a driver error says about SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlStateOf {
    /// The server refused the statement with this SQLSTATE.
    Database(SqlStateCode),
    /// The server refused the statement, and the driver gave no SQLSTATE.
    DatabaseCodeAbsent,
    /// The server refused the statement, and the driver's code is not five
    /// ASCII digits or uppercase letters. The caller still holds the driver
    /// error with the text.
    DatabaseCodeMalformed,
    /// The connection of the transaction is gone, and the driver gave no
    /// SQLSTATE: the driver reports its connection closed or broken after
    /// the error. The server rolls back the transaction of a lost
    /// connection.
    ConnectionLost,
    /// The error did not come from a server reply, and the connection is
    /// not known to be gone (encoding, decoding, another driver failure).
    NotADatabaseError,
}

impl SqlStateOf {
    /// The classification of a server error whose driver code text is
    /// `code`. Pure.
    pub fn of_database_error_code(code: Option<&str>) -> Self {
        match code.map(SqlStateCode::parse) {
            Some(Ok(state)) => Self::Database(state),
            Some(Err(_)) => Self::DatabaseCodeMalformed,
            None => Self::DatabaseCodeAbsent,
        }
    }
}
