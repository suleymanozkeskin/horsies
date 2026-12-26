//! Direct RFC 8259 UTF-8 JSON bytes -> Python object parser.
//!
//! Avoids UTF-8 `str` decoding in Python, Python `json.loads` overhead, and
//! intermediate `serde_json::Value` trees. Supports slicing nested `EncodedValue`
//! object fields directly into `_RawJson` without building or re-encoding them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyFrozenSet, PyList, PyString};

use crate::encode::RawJson;

/// Matches `STORED_JSON_NESTING_MAXIMUM` / `MAX_STORED_JSON_DEPTH`.
const MAX_JSON_DEPTH: usize = 300;

static BUILTINS_INT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn py_int_from_str<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
    let int_fn = BUILTINS_INT
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py
                .import("builtins")?
                .getattr(pyo3::intern!(py, "int"))?
                .unbind())
        })?
        .bind(py);
    int_fn.call1((text,))
}

struct JsonParser<'a, 'py> {
    py: Python<'py>,
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    raw_keys: Option<&'a Bound<'py, PyFrozenSet>>,
}

impl<'a, 'py> JsonParser<'a, 'py> {
    fn new(py: Python<'py>, src: &'a str, raw_keys: Option<&'a Bound<'py, PyFrozenSet>>) -> Self {
        Self {
            py,
            src,
            bytes: src.as_bytes(),
            pos: 0,
            raw_keys,
        }
    }

    fn err(&self, msg: &str) -> PyErr {
        PyValueError::new_err(format!("{msg} at byte {}", self.pos))
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> PyResult<Bound<'py, PyAny>> {
        if depth > MAX_JSON_DEPTH {
            return Err(self.err("JSON nesting depth exceeds maximum"));
        }
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(self.err("unexpected end of JSON input"));
        };
        match b {
            b'n' => self.parse_null(),
            b't' => self.parse_true(),
            b'f' => self.parse_false(),
            b'"' => Ok(self.parse_py_string()?.into_any()),
            b'[' => self.parse_array(depth + 1),
            b'{' => self.parse_object(depth + 1),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => Err(self.err("unexpected JSON token")),
        }
    }

    fn parse_null(&mut self) -> PyResult<Bound<'py, PyAny>> {
        if self.bytes[self.pos..].starts_with(b"null") {
            self.pos += 4;
            Ok(self.py.None().into_bound(self.py))
        } else {
            Err(self.err("expected 'null'"))
        }
    }

    fn parse_true(&mut self) -> PyResult<Bound<'py, PyAny>> {
        if self.bytes[self.pos..].starts_with(b"true") {
            self.pos += 4;
            Ok(true.into_pyobject(self.py)?.to_owned().into_any())
        } else {
            Err(self.err("expected 'true'"))
        }
    }

    fn parse_false(&mut self) -> PyResult<Bound<'py, PyAny>> {
        if self.bytes[self.pos..].starts_with(b"false") {
            self.pos += 5;
            Ok(false.into_pyobject(self.py)?.to_owned().into_any())
        } else {
            Err(self.err("expected 'false'"))
        }
    }

    fn parse_py_string(&mut self) -> PyResult<Bound<'py, PyString>> {
        self.pos += 1; // opening '"'
        let start = self.pos;
        while let Some(&b) = self.bytes.get(self.pos) {
            if b == b'"' {
                let s = &self.src[start..self.pos];
                self.pos += 1;
                return Ok(PyString::new(self.py, s));
            }
            if b == b'\\' {
                let unescaped = self.parse_escaped_string(start)?;
                return Ok(PyString::new(self.py, &unescaped));
            }
            if b < 0x20 {
                return Err(self.err("unescaped control character in JSON string"));
            }
            self.pos += 1;
        }
        Err(self.err("unterminated JSON string"))
    }

    fn parse_escaped_string(&mut self, start: usize) -> PyResult<String> {
        let mut out = String::with_capacity(self.pos - start + 16);
        out.push_str(&self.src[start..self.pos]);
        while let Some(&b) = self.bytes.get(self.pos) {
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                self.push_escape(&mut out)?;
                continue;
            }
            if b < 0x20 {
                return Err(self.err("unescaped control character in JSON string"));
            }
            let ch_start = self.pos;
            self.pos += 1;
            while self.pos < self.bytes.len() && (self.bytes[self.pos] & 0xC0) == 0x80 {
                self.pos += 1;
            }
            out.push_str(&self.src[ch_start..self.pos]);
        }
        Err(self.err("unterminated JSON string"))
    }

    fn push_escape(&mut self, out: &mut String) -> PyResult<()> {
        let Some(&esc) = self.bytes.get(self.pos) else {
            return Err(self.err("unterminated escape sequence"));
        };
        self.pos += 1;
        match esc {
            b'"' => out.push('"'),
            b'\\' => out.push('\\'),
            b'/' => out.push('/'),
            b'b' => out.push('\x08'),
            b'f' => out.push('\x0c'),
            b'n' => out.push('\n'),
            b'r' => out.push('\r'),
            b't' => out.push('\t'),
            b'u' => {
                let unit = self.parse_hex4()?;
                if (0xD800..=0xDBFF).contains(&unit) {
                    if !self.bytes[self.pos..].starts_with(b"\\u") {
                        return Err(self.err("unpaired high UTF-16 surrogate in JSON string"));
                    }
                    self.pos += 2;
                    let low = self.parse_hex4()?;
                    if !(0xDC00..=0xDFFF).contains(&low) {
                        return Err(self.err("invalid low UTF-16 surrogate in JSON string"));
                    }
                    let cp = 0x10000 + (((unit as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                    let ch = char::from_u32(cp)
                        .ok_or_else(|| self.err("invalid Unicode scalar value"))?;
                    out.push(ch);
                } else if (0xDC00..=0xDFFF).contains(&unit) {
                    return Err(self.err("unpaired low UTF-16 surrogate in JSON string"));
                } else {
                    let ch = char::from_u32(unit as u32)
                        .ok_or_else(|| self.err("invalid Unicode scalar value"))?;
                    out.push(ch);
                }
            }
            _ => return Err(self.err("invalid escape sequence in JSON string")),
        }
        Ok(())
    }

    fn parse_hex4(&mut self) -> PyResult<u16> {
        if self.pos + 4 > self.bytes.len() {
            return Err(self.err("truncated \\uXXXX escape"));
        }
        let mut val = 0u16;
        for &b in &self.bytes[self.pos..self.pos + 4] {
            let digit = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err(self.err("invalid hex digit in \\uXXXX escape")),
            };
            val = (val << 4) | digit;
        }
        self.pos += 4;
        Ok(val)
    }

    fn parse_number(&mut self) -> PyResult<Bound<'py, PyAny>> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(self.err("leading zeros are not allowed in JSON numbers"));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(self.err("invalid JSON number")),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err("missing digits after decimal point"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err("missing digits in exponent"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let text = &self.src[start..self.pos];
        if is_float {
            let f: f64 = text.parse().map_err(|_| self.err("invalid JSON float"))?;
            return Ok(f.into_pyobject(self.py)?.into_any());
        }
        if let Ok(i) = text.parse::<i64>() {
            return Ok(i.into_pyobject(self.py)?.into_any());
        }
        if let Ok(u) = text.parse::<u64>() {
            return Ok(u.into_pyobject(self.py)?.into_any());
        }
        py_int_from_str(self.py, text)
    }

    fn parse_array(&mut self, depth: usize) -> PyResult<Bound<'py, PyAny>> {
        self.pos += 1; // '['
        let list = PyList::empty(self.py);
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(list.into_any());
        }
        loop {
            let item = self.parse_value(depth)?;
            list.append(item)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(list.into_any());
                }
                _ => return Err(self.err("expected ',' or ']' in JSON array")),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> PyResult<Bound<'py, PyAny>> {
        self.pos += 1; // '{'
        let dict = PyDict::new(self.py);
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(dict.into_any());
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(self.err("expected string key in JSON object"));
            }
            let key = self.parse_py_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(self.err("expected ':' after object key"));
            }
            self.pos += 1;
            let keep_raw = match self.raw_keys {
                Some(keys) => keys.contains(&key)?,
                None => false,
            };
            let val = if keep_raw {
                self.parse_raw_slice(depth)?
            } else {
                self.parse_value(depth)?
            };
            dict.set_item(key, val)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(dict.into_any());
                }
                _ => return Err(self.err("expected ',' or '}' in JSON object")),
            }
        }
    }

    /// Skip and validate a JSON value while preserving its canonical UTF-8 text
    /// directly as `_RawJson` (zero intermediate Python dicts/lists or re-encoding).
    fn parse_raw_slice(&mut self, depth: usize) -> PyResult<Bound<'py, PyAny>> {
        self.skip_ws();
        let start = self.pos;
        let mut had_ws = false;
        self.skip_value_syntax(depth, &mut had_ws)?;
        let raw_slice = &self.src[start..self.pos];
        let text = if had_ws {
            compact_json_slice(raw_slice)
        } else {
            raw_slice.to_owned()
        };
        Ok(Bound::new(self.py, RawJson::from_text(text))?.into_any())
    }

    fn skip_value_syntax(&mut self, depth: usize, had_ws: &mut bool) -> PyResult<()> {
        if depth > MAX_JSON_DEPTH {
            return Err(self.err("JSON nesting depth exceeds maximum"));
        }
        let ws_start = self.pos;
        self.skip_ws();
        if self.pos > ws_start {
            *had_ws = true;
        }
        let Some(b) = self.peek() else {
            return Err(self.err("unexpected end of JSON input"));
        };
        match b {
            b'n' if self.bytes[self.pos..].starts_with(b"null") => {
                self.pos += 4;
                Ok(())
            }
            b't' if self.bytes[self.pos..].starts_with(b"true") => {
                self.pos += 4;
                Ok(())
            }
            b'f' if self.bytes[self.pos..].starts_with(b"false") => {
                self.pos += 5;
                Ok(())
            }
            b'"' => {
                let _ = self.parse_py_string()?;
                Ok(())
            }
            b'-' | b'0'..=b'9' => {
                let _ = self.parse_number()?;
                Ok(())
            }
            b'[' => self.skip_array_syntax(depth + 1, had_ws),
            b'{' => self.skip_object_syntax(depth + 1, had_ws),
            _ => Err(self.err("unexpected JSON token")),
        }
    }

    fn skip_array_syntax(&mut self, depth: usize, had_ws: &mut bool) -> PyResult<()> {
        self.pos += 1;
        let ws_start = self.pos;
        self.skip_ws();
        if self.pos > ws_start {
            *had_ws = true;
        }
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.skip_value_syntax(depth, had_ws)?;
            let ws_after = self.pos;
            self.skip_ws();
            if self.pos > ws_after {
                *had_ws = true;
            }
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => return Err(self.err("expected ',' or ']' in JSON array")),
            }
        }
    }

    fn skip_object_syntax(&mut self, depth: usize, had_ws: &mut bool) -> PyResult<()> {
        self.pos += 1;
        let ws_start = self.pos;
        self.skip_ws();
        if self.pos > ws_start {
            *had_ws = true;
        }
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            let ws_key = self.pos;
            self.skip_ws();
            if self.pos > ws_key {
                *had_ws = true;
            }
            if self.peek() != Some(b'"') {
                return Err(self.err("expected string key in JSON object"));
            }
            let _ = self.parse_py_string()?;
            let ws_colon = self.pos;
            self.skip_ws();
            if self.pos > ws_colon {
                *had_ws = true;
            }
            if self.peek() != Some(b':') {
                return Err(self.err("expected ':' after object key"));
            }
            self.pos += 1;
            self.skip_value_syntax(depth, had_ws)?;
            let ws_after = self.pos;
            self.skip_ws();
            if self.pos > ws_after {
                *had_ws = true;
            }
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => return Err(self.err("expected ',' or '}' in JSON object")),
            }
        }
    }
}

fn compact_json_slice(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut in_str = false;
    let mut escape = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_str {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i] & 0xC0) == 0x80 {
                i += 1;
            }
            out.push_str(&raw[start..i]);
            if escape {
                escape = false;
            } else if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                in_str = false;
            }
        } else if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        } else {
            if b == b'"' {
                in_str = true;
            }
            out.push(b as char);
            i += 1;
        }
    }
    out
}

/// Parse UTF-8 JSON bytes directly into Python objects without Python `json.loads`.
/// When `raw_keys` is provided, object fields whose keys are in `raw_keys` are
/// sliced directly into `_RawJson` without building intermediate Python objects.
#[pyfunction]
#[pyo3(signature = (raw, raw_keys=None))]
pub fn parse_json_bytes<'py>(
    py: Python<'py>,
    raw: &[u8],
    raw_keys: Option<&Bound<'py, PyFrozenSet>>,
) -> PyResult<Bound<'py, PyAny>> {
    let src = std::str::from_utf8(raw).map_err(|err| {
        PyValueError::new_err(format!(
            "byte {} does not start a valid UTF-8 sequence",
            err.valid_up_to()
        ))
    })?;
    let mut parser = JsonParser::new(py, src, raw_keys);
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(parser.err("trailing data after JSON value"));
    }
    Ok(value)
}

pub fn add_decode(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(parse_json_bytes, module)?)
}
