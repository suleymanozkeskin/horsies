//! The reader of the binary payload of a text form.

use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use super::envelope::{TextFormError, TextFormKind};

pub(crate) struct BinaryReader<'a> {
    buf: &'a [u8],
    pos: usize,
    expected: TextFormKind,
}

impl<'a> BinaryReader<'a> {
    pub(crate) fn new(buf: &'a [u8], expected: TextFormKind) -> Self {
        Self {
            buf,
            pos: 0,
            expected,
        }
    }

    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8], TextFormError> {
        let end = self.pos.checked_add(n).ok_or(TextFormError::Malformed {
            expected: self.expected,
            reason: "length overflow",
        })?;
        if end > self.buf.len() {
            return Err(TextFormError::Malformed {
                expected: self.expected,
                reason: "unexpected end of payload",
            });
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8, TextFormError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn read_i16(&mut self) -> Result<i16, TextFormError> {
        let s = self.take(2)?;
        Ok(i16::from_be_bytes([s[0], s[1]]))
    }

    pub(crate) fn read_u16(&mut self) -> Result<u16, TextFormError> {
        let s = self.take(2)?;
        Ok(u16::from_be_bytes([s[0], s[1]]))
    }

    pub(crate) fn read_i32(&mut self) -> Result<i32, TextFormError> {
        let s = self.take(4)?;
        Ok(i32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub(crate) fn read_u32(&mut self) -> Result<u32, TextFormError> {
        let s = self.take(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub(crate) fn read_i64(&mut self) -> Result<i64, TextFormError> {
        let s = self.take(8)?;
        Ok(i64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64, TextFormError> {
        let s = self.take(8)?;
        Ok(u64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub(crate) fn read_uuid(&mut self) -> Result<Uuid, TextFormError> {
        let s = self.take(16)?;
        let mut arr = [0_u8; 16];
        arr.copy_from_slice(s);
        Ok(Uuid::from_bytes(arr))
    }

    pub(crate) fn read_bytes(&mut self) -> Result<Vec<u8>, TextFormError> {
        let len = usize::try_from(self.read_u32()?).map_err(|_| TextFormError::Malformed {
            expected: self.expected,
            reason: "field length overflow",
        })?;
        Ok(self.take(len)?.to_vec())
    }

    pub(crate) fn read_string(&mut self) -> Result<String, TextFormError> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes).map_err(|_| TextFormError::Malformed {
            expected: self.expected,
            reason: "invalid UTF-8 string in payload",
        })
    }

    pub(crate) fn read_timestamp(&mut self) -> Result<DateTime<Utc>, TextFormError> {
        let micros = self.read_i64()?;
        Utc.timestamp_micros(micros)
            .single()
            .ok_or(TextFormError::Malformed {
                expected: self.expected,
                reason: "out-of-range timestamp",
            })
    }

    pub(crate) fn read_duration(&mut self) -> Result<Duration, TextFormError> {
        let secs = self.read_u64()?;
        let nanos = self.read_u32()?;
        if nanos >= 1_000_000_000 {
            return Err(TextFormError::Malformed {
                expected: self.expected,
                reason: "invalid duration subsec nanos",
            });
        }
        Ok(Duration::new(secs, nanos))
    }

    pub(crate) fn finish(self) -> Result<(), TextFormError> {
        if self.pos != self.buf.len() {
            return Err(TextFormError::Malformed {
                expected: self.expected,
                reason: "trailing bytes in payload",
            });
        }
        Ok(())
    }
}
