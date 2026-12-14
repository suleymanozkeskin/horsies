//! The texts of a refusal and of a defect, each with its byte bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::terminalization::truncate_utf8_to_bytes;
use crate::core::defaults::ERROR_MESSAGE_MAXIMUM;

/// The most bytes of the detail of a refusal.
pub const REFUSAL_DETAIL_MAXIMUM_BYTES: usize = 1_024;

/// The text that ends a detail that was cut.
pub const TRUNCATION_MARK: &str = " [truncated]";

/// The most bytes of a text that a host gives (a panic message, an error
/// message): the bound of the message of a task end.
pub const HOST_TEXT_MAXIMUM_BYTES: usize = ERROR_MESSAGE_MAXIMUM;

/// The schema versions that a schema refusal of the connect states as
/// numbers. A refusal of any other cause states none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaVersionFacts {
    /// The refusal states no schema version.
    NotStated,
    /// The database holds a schema below this build: `found` is its newest
    /// version, `client` the version of this build.
    Older { found: i64, client: i64 },
    /// The database holds a schema above this build, and the build is older
    /// than the oldest version that the database serves: `found` is its
    /// newest version, `client` the version of this build, `minimum_compatible`
    /// the oldest build version that the database serves.
    Newer {
        found: i64,
        client: i64,
        minimum_compatible: i64,
    },
}

/// The detail of a refusal: at most [`REFUSAL_DETAIL_MAXIMUM_BYTES`] bytes. A
/// longer text is cut on a character boundary and ends with
/// [`TRUNCATION_MARK`], so the whole text keeps within the bound. A schema
/// refusal of the connect also carries its versions as numbers
/// ([`SchemaVersionFacts`]); the numbers are not part of the text and do not
/// cross a wire. Frozen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalDetail {
    /// A boxed text and boxed numbers take 24 bytes together, the size of a
    /// `String`: a [`crate::refusal::Refusal`], which every fallible call
    /// returns in its error, stays under the size that clippy allows for an
    /// error.
    text: Box<str>,
    /// `None` is [`SchemaVersionFacts::NotStated`].
    schema_versions: Option<Box<SchemaVersionFacts>>,
}

impl RefusalDetail {
    /// The detail of `text`: `text` itself when it fits, else its cut form.
    /// It states no schema version. Pure.
    pub fn new(text: &str) -> Self {
        Self::with_schema_versions(text, SchemaVersionFacts::NotStated)
    }

    /// The detail of `text` (cut as in [`RefusalDetail::new`]) that carries
    /// the schema versions `schema_versions`. Pure.
    pub fn with_schema_versions(text: &str, schema_versions: SchemaVersionFacts) -> Self {
        let text = match text.len() <= REFUSAL_DETAIL_MAXIMUM_BYTES {
            true => text.to_owned(),
            false => {
                let room = REFUSAL_DETAIL_MAXIMUM_BYTES - TRUNCATION_MARK.len();
                let mut cut = truncate_utf8_to_bytes(text, room);
                cut.push_str(TRUNCATION_MARK);
                cut
            }
        };
        let schema_versions = match schema_versions {
            SchemaVersionFacts::NotStated => None,
            stated @ (SchemaVersionFacts::Older { .. } | SchemaVersionFacts::Newer { .. }) => {
                Some(Box::new(stated))
            }
        };
        Self {
            text: text.into_boxed_str(),
            schema_versions,
        }
    }

    /// The detail text.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The schema versions that the refusal states as numbers.
    pub fn schema_versions(&self) -> SchemaVersionFacts {
        match &self.schema_versions {
            None => SchemaVersionFacts::NotStated,
            Some(stated) => **stated,
        }
    }
}

/// A text from a host or from a panic: at most [`HOST_TEXT_MAXIMUM_BYTES`]
/// bytes, cut on a character boundary. Frozen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedText(String);

impl BoundedText {
    /// The bounded form of `text`. Pure.
    pub fn new(text: &str) -> Self {
        Self(truncate_utf8_to_bytes(text, HOST_TEXT_MAXIMUM_BYTES))
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod size_tests {
    use super::*;

    /// A detail is as large as a `String`: the numbers of a schema refusal
    /// do not grow the error of every fallible call.
    #[test]
    fn a_detail_with_schema_versions_is_no_larger_than_a_string() {
        assert_eq!(
            std::mem::size_of::<RefusalDetail>(),
            std::mem::size_of::<String>()
        );
    }

    #[test]
    fn a_detail_keeps_its_text_and_its_versions() {
        let versions = SchemaVersionFacts::Newer {
            found: 3,
            client: 1,
            minimum_compatible: 2,
        };
        let detail = RefusalDetail::with_schema_versions("text", versions);
        assert_eq!(detail.as_str(), "text");
        assert_eq!(detail.schema_versions(), versions);
        assert_eq!(
            RefusalDetail::new("plain").schema_versions(),
            SchemaVersionFacts::NotStated
        );
    }
}
