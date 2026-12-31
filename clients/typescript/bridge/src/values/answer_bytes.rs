//! The bytes that an answer of JavaScript brings to the core.
//!
//! A napi-rs `Uint8Array` is a raw pointer into JavaScript memory. JavaScript can write that
//! memory again, or detach and free it, as soon as its settle call returned: a codec that
//! fills one output buffer for each call does the first. So an answer holds [`AnswerBytes`],
//! which copies the bytes when it is read. `call::callback` reads an answer on the JavaScript
//! thread, inside the settle call. That is the one copy of the bytes: the core takes the
//! vector as it is.

use napi::bindgen_prelude::{
    sys, FromNapiValue, TypeName, Uint8Array, Uint8ArraySlice, ValidateNapiValue,
};
use napi::ValueType;

/// Bytes of an answer, in memory of Rust.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnswerBytes(Vec<u8>);

impl AnswerBytes {
    /// The bytes. Copies nothing.
    pub fn into_vec(self) -> Vec<u8> {
        self.0
    }

    #[cfg(test)]
    pub fn of(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

impl TypeName for AnswerBytes {
    fn type_name() -> &'static str {
        Uint8Array::type_name()
    }

    fn value_type() -> ValueType {
        Uint8Array::value_type()
    }
}

impl ValidateNapiValue for AnswerBytes {
    unsafe fn validate(
        env: sys::napi_env,
        napi_val: sys::napi_value,
    ) -> napi::Result<sys::napi_value> {
        // SAFETY: the caller gives a live value of `env` on its JavaScript thread.
        unsafe { Uint8Array::validate(env, napi_val) }
    }
}

impl FromNapiValue for AnswerBytes {
    /// Copies the bytes of the `Uint8Array` `napi_val`. Keeps no reference to it.
    unsafe fn from_napi_value(env: sys::napi_env, napi_val: sys::napi_value) -> napi::Result<Self> {
        // SAFETY: the caller gives a live value of `env` on its JavaScript thread. No JavaScript
        // runs before the copy ends, so nothing writes or frees the memory of the slice.
        let bytes = unsafe { Uint8ArraySlice::from_napi_value(env, napi_val) }?;
        Ok(Self(bytes.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};

    fn sources(folder: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(folder).expect("read a source folder") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                sources(&path, found);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                found.push(path);
            }
        }
    }

    fn words(text: &str) -> impl Iterator<Item = &str> {
        text.split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .filter(|word| !word.is_empty())
    }

    /// No answer of a `JsCallback` holds a pointer into JavaScript memory, at any depth.
    #[test]
    fn no_answer_of_a_callback_holds_a_javascript_buffer() {
        let mut files = Vec::new();
        sources(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut files,
        );
        let mut bodies: BTreeMap<String, String> = BTreeMap::new();
        let mut open: BTreeSet<String> = BTreeSet::new();
        for file in files {
            let text = std::fs::read_to_string(&file).expect("read a source file");
            let shipped = text.split("\nmod tests {").next().unwrap_or_default();
            let code: String = shipped
                .lines()
                .filter(|line| {
                    let line = line.trim_start();
                    // An attribute can name the TypeScript type `Uint8Array`.
                    !line.starts_with("//") && !line.starts_with("#[")
                })
                .collect::<Vec<_>>()
                .join("\n");
            for kind in ["pub struct ", "pub enum "] {
                for item in code.split(kind).skip(1) {
                    let name = words(item).next().expect("a type name").to_owned();
                    let body = item.split("\n}").next().unwrap_or_default();
                    let _one_type_of_a_name = bodies.insert(name, body.to_owned());
                }
            }
            for used in code.split("JsCallback<").skip(1) {
                let inside = used.split('>').next().unwrap_or_default();
                if let Some((_argument, answer)) = inside.split_once(',') {
                    open.extend(words(answer).map(str::to_owned));
                }
            }
        }
        for known in [
            "NativeCodecAnswer",
            "NativeTaskAnswer",
            "NativeCallerAnswer",
        ] {
            assert!(
                open.contains(known),
                "the scan did not find {known}: {open:?}"
            );
        }
        let mut seen = BTreeSet::new();
        while let Some(name) = open.pop_first() {
            let Some(body) = bodies.get(&name) else {
                continue;
            };
            if !seen.insert(name.clone()) {
                continue;
            }
            for buffer in ["Uint8Array", "Buffer", "ArrayBuffer", "Uint8ArraySlice"] {
                assert!(
                    !words(body).any(|word| word == buffer),
                    "the answer type {name} holds a {buffer}: use AnswerBytes"
                );
            }
            open.extend(words(body).map(str::to_owned));
        }
        assert!(seen.contains("NativeCallerCell"), "{seen:?}");
    }
}
