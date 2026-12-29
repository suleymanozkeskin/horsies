//! A local OTLP/HTTP trace collector for the live tests: it answers each request with 200, keeps the body of each, and
//! reads the spans of the protobuf (field numbers of `opentelemetry.proto.trace.v1`).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// An attribute value of a span: a text or a whole number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttributeValue {
    Text(String),
    Number(u64),
}

/// The facts of one span that the tests look at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanFacts {
    pub name: String,
    pub trace_id: String,
    pub parent_span_id: String,
    pub attributes: BTreeMap<String, AttributeValue>,
    /// 0 unset, 1 ok, 2 error.
    pub status_code: u64,
}

impl SpanFacts {
    pub fn text(&self, key: &str) -> Option<&str> {
        match self.attributes.get(key) {
            Some(AttributeValue::Text(text)) => Some(text),
            Some(AttributeValue::Number(_)) | None => None,
        }
    }

    pub fn number(&self, key: &str) -> Option<u64> {
        match self.attributes.get(key) {
            Some(AttributeValue::Number(number)) => Some(*number),
            Some(AttributeValue::Text(_)) | None => None,
        }
    }
}

/// The bodies of the requests that the collector received.
pub type Bodies = Arc<Mutex<Vec<Vec<u8>>>>;

/// The endpoint of a started collector, and its bodies.
pub struct Collector {
    pub endpoint: String,
    bodies: Bodies,
}

impl Collector {
    /// Binds a port on the loopback address and serves it on threads of this process.
    pub fn start() -> std::io::Result<Collector> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        let bodies: Bodies = Arc::default();
        let store = Arc::clone(&bodies);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let store = Arc::clone(&store);
                std::thread::spawn(move || serve_connection(stream, &store));
            }
        });
        Ok(Collector {
            endpoint: format!("http://127.0.0.1:{port}/v1/traces"),
            bodies,
        })
    }

    /// The spans received so far, in the order of arrival.
    pub fn spans(&self) -> Result<Vec<SpanFacts>, String> {
        let bodies = self
            .bodies
            .lock()
            .map_err(|_poisoned| "the collector store is poisoned".to_owned())?;
        let mut spans = Vec::new();
        for body in bodies.iter() {
            spans.extend(spans_of(body)?);
        }
        Ok(spans)
    }

    pub fn body_count(&self) -> usize {
        self.bodies.lock().map(|bodies| bodies.len()).unwrap_or(0)
    }
}

fn serve_connection(mut stream: TcpStream, store: &Bodies) {
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        pending.extend_from_slice(&chunk[..read]);
        while let Some((head_length, total_length)) = complete_request(&pending) {
            if let Ok(mut bodies) = store.lock() {
                bodies.push(pending[head_length..total_length].to_vec());
            }
            pending.drain(..total_length);
            let reply = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n";
            if stream.write_all(reply).is_err() {
                return;
            }
        }
    }
}

/// The length of the head and of the whole first request in `bytes`, when it is complete.
fn complete_request(bytes: &[u8]) -> Option<(usize, usize)> {
    let head_length = bytes.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
    let head = String::from_utf8_lossy(&bytes[..head_length]).to_ascii_lowercase();
    let body_length = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    (bytes.len() >= head_length + body_length).then_some((head_length, head_length + body_length))
}

/// One field of a protobuf message: its number and its value.
struct Field<'a> {
    number: u64,
    value: FieldValue<'a>,
}

enum FieldValue<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

fn read_varint(data: &[u8], at: &mut usize) -> Result<u64, String> {
    let mut value: u64 = 0;
    let mut shift = 0_u32;
    loop {
        let byte = *data
            .get(*at)
            .ok_or("a varint ends past the end of the message")?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        if shift > 63 {
            return Err("a varint is longer than 10 bytes".to_owned());
        }
    }
}

fn fields_of(data: &[u8]) -> Result<Vec<Field<'_>>, String> {
    let mut fields = Vec::new();
    let mut at = 0;
    while at < data.len() {
        let key = read_varint(data, &mut at)?;
        let (number, wire) = (key >> 3, key & 7);
        let value = match wire {
            0 => FieldValue::Varint(read_varint(data, &mut at)?),
            2 => {
                let length = usize::try_from(read_varint(data, &mut at)?)
                    .map_err(|error| error.to_string())?;
                let end = at
                    .checked_add(length)
                    .filter(|end| *end <= data.len())
                    .ok_or("a field ends past the message")?;
                let bytes = &data[at..end];
                at = end;
                FieldValue::Bytes(bytes)
            }
            1 | 5 => {
                let length = if wire == 1 { 8 } else { 4 };
                let end = at
                    .checked_add(length)
                    .filter(|end| *end <= data.len())
                    .ok_or("a field ends past the message")?;
                let bytes = &data[at..end];
                at = end;
                FieldValue::Bytes(bytes)
            }
            other => return Err(format!("the protobuf has the wire type {other}")),
        };
        fields.push(Field { number, value });
    }
    Ok(fields)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn attribute_of(entry: &[u8]) -> Result<(String, AttributeValue), String> {
    let mut key = String::new();
    let mut value = AttributeValue::Text(String::new());
    for field in fields_of(entry)? {
        match (field.number, field.value) {
            (1, FieldValue::Bytes(bytes)) => key = String::from_utf8_lossy(bytes).into_owned(),
            (2, FieldValue::Bytes(any_value)) => {
                for inner in fields_of(any_value)? {
                    match (inner.number, inner.value) {
                        (1, FieldValue::Bytes(bytes)) => {
                            value =
                                AttributeValue::Text(String::from_utf8_lossy(bytes).into_owned())
                        }
                        (3, FieldValue::Varint(number)) => value = AttributeValue::Number(number),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    Ok((key, value))
}

fn span_of(data: &[u8]) -> Result<SpanFacts, String> {
    let mut span = SpanFacts {
        name: String::new(),
        trace_id: String::new(),
        parent_span_id: String::new(),
        attributes: BTreeMap::new(),
        status_code: 0,
    };
    for field in fields_of(data)? {
        match (field.number, field.value) {
            (1, FieldValue::Bytes(bytes)) => span.trace_id = hex(bytes),
            (4, FieldValue::Bytes(bytes)) => span.parent_span_id = hex(bytes),
            (5, FieldValue::Bytes(bytes)) => {
                span.name = String::from_utf8_lossy(bytes).into_owned()
            }
            (9, FieldValue::Bytes(bytes)) => {
                let (key, value) = attribute_of(bytes)?;
                let _previous = span.attributes.insert(key, value);
            }
            (15, FieldValue::Bytes(status)) => {
                for inner in fields_of(status)? {
                    if let (3, FieldValue::Varint(code)) = (inner.number, inner.value) {
                        span.status_code = code;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(span)
}

/// The spans of one `ExportTraceServiceRequest` body: resource spans (1), scope spans (2), spans (2).
pub fn spans_of(body: &[u8]) -> Result<Vec<SpanFacts>, String> {
    let mut spans = Vec::new();
    for resource in fields_of(body)? {
        let (1, FieldValue::Bytes(resource_bytes)) = (resource.number, resource.value) else {
            continue;
        };
        for scope in fields_of(resource_bytes)? {
            let (2, FieldValue::Bytes(scope_bytes)) = (scope.number, scope.value) else {
                continue;
            };
            for span in fields_of(scope_bytes)? {
                if let (2, FieldValue::Bytes(span_bytes)) = (span.number, span.value) {
                    spans.push(span_of(span_bytes)?);
                }
            }
        }
    }
    Ok(spans)
}
