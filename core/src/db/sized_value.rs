//! The encoded size of a parameter value, known before the driver writes it.
//!
//! The driver encodes the parameters of a statement one after the other into
//! one buffer, which grows when a value does not fit, by at least its own
//! size. A connection keeps that buffer. So the room for all values is made
//! once, before the first of them ([`super::statement`]), from these sizes.

use std::borrow::Cow;

use chrono::{DateTime, Utc};
use tokio_postgres::types::ToSql;
use uuid::Uuid;

/// The bytes before the elements of an array of one dimension: the count of
/// dimensions, the flag for nulls, the type of the elements, the length and
/// the lower bound, 4 bytes each.
const ARRAY_HEADER_BYTES: usize = 20;

/// The length that stands before each value, and before each array element.
pub(super) const VALUE_LENGTH_BYTES: usize = 4;

/// A parameter value that knows the bytes of its encoding in the binary format
/// of PostgreSQL, without the 4-byte length before it. A null has none.
///
/// The size is exact for each type that has an implementation. A size that
/// differs from the written bytes costs memory or a growth of the buffer, and
/// changes no value.
pub trait SizedValue: ToSql + Sync {
    /// The bytes that [`ToSql::to_sql`] writes for this value. Pure.
    fn encoded_bytes(&self) -> usize;
}

macro_rules! fixed_size {
    ($($value:ty => $bytes:literal),+ $(,)?) => {
        $(impl SizedValue for $value {
            fn encoded_bytes(&self) -> usize {
                $bytes
            }
        })+
    };
}

fixed_size! {
    bool => 1,
    i16 => 2,
    i32 => 4,
    u32 => 4,
    i64 => 8,
    f32 => 4,
    f64 => 8,
    Uuid => 16,
    DateTime<Utc> => 8,
}

macro_rules! size_of_the_bytes {
    ($($value:ty),+ $(,)?) => {
        $(impl SizedValue for $value {
            fn encoded_bytes(&self) -> usize {
                self.len()
            }
        })+
    };
}

size_of_the_bytes! { &[u8], Vec<u8>, Cow<'_, [u8]>, &str, String, Cow<'_, str>, Box<str> }

/// The bytes of an array with `elements`, each with its length. Pure.
fn array_bytes<'e, T: SizedValue + 'e>(elements: impl Iterator<Item = &'e T>) -> usize {
    elements.fold(ARRAY_HEADER_BYTES, |bytes, element| {
        bytes + VALUE_LENGTH_BYTES + element.encoded_bytes()
    })
}

impl<T: SizedValue> SizedValue for &[T] {
    fn encoded_bytes(&self) -> usize {
        array_bytes(self.iter())
    }
}

impl<T: SizedValue> SizedValue for Vec<T> {
    fn encoded_bytes(&self) -> usize {
        array_bytes(self.iter())
    }
}

impl<T: SizedValue> SizedValue for Option<T> {
    fn encoded_bytes(&self) -> usize {
        self.as_ref().map_or(0, SizedValue::encoded_bytes)
    }
}

impl<T: SizedValue> SizedValue for &T {
    fn encoded_bytes(&self) -> usize {
        (*self).encoded_bytes()
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use tokio_postgres::types::{IsNull, Type};

    use super::*;

    /// Asserts that `value` says the bytes that the driver writes for it.
    #[track_caller]
    fn assert_exact(value: &dyn SizedValue, ty: &Type) {
        let mut out = BytesMut::new();
        let written = value.to_sql_checked(ty, &mut out);
        assert!(
            matches!(written, Ok(IsNull::Yes | IsNull::No)),
            "{value:?} as {ty}"
        );
        assert_eq!(value.encoded_bytes(), out.len(), "{value:?} as {ty}");
    }

    #[test]
    fn the_size_of_one_value_is_the_bytes_that_the_driver_writes() {
        let bytes: &[u8] = b"\x00{\"a\":1}";
        assert_exact(&true, &Type::BOOL);
        assert_exact(&-2_i16, &Type::INT2);
        assert_exact(&3_i32, &Type::INT4);
        assert_exact(&4_u32, &Type::OID);
        assert_exact(&5_i64, &Type::INT8);
        assert_exact(&6.5_f32, &Type::FLOAT4);
        assert_exact(&7.5_f64, &Type::FLOAT8);
        assert_exact(&Uuid::from_u128(8), &Type::UUID);
        assert_exact(&DateTime::<Utc>::UNIX_EPOCH, &Type::TIMESTAMPTZ);
        assert_exact(&bytes, &Type::BYTEA);
        assert_exact(&bytes.to_vec(), &Type::BYTEA);
        assert_exact(&Cow::Borrowed(bytes), &Type::BYTEA);
        assert_exact(&"é \u{1f}", &Type::TEXT);
        assert_exact(&"é".to_owned(), &Type::TEXT);
        assert_exact(&Cow::Borrowed("é"), &Type::TEXT);
        assert_exact(&Box::<str>::from("é"), &Type::TEXT);
        assert_exact(&&9_i32, &Type::INT4);
        assert_exact(&Some(10_i64), &Type::INT8);
        assert_exact(&None::<i64>, &Type::INT8);
    }

    #[test]
    fn the_size_of_an_array_has_its_header_and_the_length_of_each_element() {
        let nothing: [Option<&[u8]>; 0] = [];
        assert_exact(&nothing.as_slice(), &Type::BYTEA_ARRAY);
        assert_exact(
            &vec![Some(b"\x001".as_slice()), None, Some(b"".as_slice())],
            &Type::BYTEA_ARRAY,
        );
        assert_exact(&vec!["a".to_owned(), "bc".to_owned()], &Type::TEXT_ARRAY);
        assert_exact(&vec![Uuid::nil(), Uuid::max()], &Type::UUID_ARRAY);
        assert_exact(&[Some(1_i16), None].as_slice(), &Type::INT2_ARRAY);
    }
}
