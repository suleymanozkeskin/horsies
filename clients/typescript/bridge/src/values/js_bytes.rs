//! The bytes that JavaScript gives to the core: an argument of a call, a
//! field of an object, a member of the answer of a callback.
//!
//! A napi-rs `Uint8Array` is a raw pointer into JavaScript memory. JavaScript
//! can write that memory again, or detach and free it, as soon as its call
//! returned: a codec that fills one output buffer for each call does the
//! first. The memory of a `SharedArrayBuffer` can also be written by another
//! thread (a worker of `worker_threads`) while Rust reads it, which is a data
//! race. So the bridge reads such bytes in two forms only:
//! - [`JsBytes`] copies them when the value is read, on the JavaScript thread,
//!   inside the call. That is the one copy of the bytes: the core takes the
//!   vector as it is. `call::callback` reads an answer inside the settle call.
//! - [`JsByteView`] borrows them for a call that only reads them before it
//!   returns, with no JavaScript in between.
//!
//! Both refuse a view of a `SharedArrayBuffer` ([`SHARED_MEMORY_REFUSAL`]).
//! The refusal is the error of a value of another type: a field names itself
//! (napi-rs adds `on <Object>.<field>`), and the package names the call. The
//! check is one more Node-API call per value (`napi_is_arraybuffer`).

use std::ptr;

use napi::bindgen_prelude::{sys, FromNapiValue, TypeName, Uint8Array, ValidateNapiValue};
use napi::{check_status, Error, Status, ValueType};

/// Why a view of a `SharedArrayBuffer` is refused, and what the caller does.
pub const SHARED_MEMORY_REFUSAL: &str = "a Uint8Array whose memory is a SharedArrayBuffer is \
    refused: another thread can write that memory while the core reads it. Copy the bytes into \
    a plain Uint8Array first, for example with view.slice()";

/// Bytes of JavaScript, in memory of Rust.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsBytes(Vec<u8>);

impl JsBytes {
    /// The bytes. Copies nothing.
    pub fn into_vec(self) -> Vec<u8> {
        self.0
    }

    #[cfg(test)]
    pub fn of(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

impl TypeName for JsBytes {
    fn type_name() -> &'static str {
        Uint8Array::type_name()
    }

    fn value_type() -> ValueType {
        Uint8Array::value_type()
    }
}

impl ValidateNapiValue for JsBytes {
    unsafe fn validate(
        env: sys::napi_env,
        napi_val: sys::napi_value,
    ) -> napi::Result<sys::napi_value> {
        // SAFETY: the caller gives a live value of `env` on its JavaScript thread.
        unsafe { Uint8Array::validate(env, napi_val) }
    }
}

impl FromNapiValue for JsBytes {
    /// Copies the bytes of the `Uint8Array` `napi_val`. Keeps no reference to it.
    ///
    /// Errors: `InvalidArg` for a value that is no `Uint8Array`, and
    /// [`SHARED_MEMORY_REFUSAL`] for a view of a `SharedArrayBuffer`.
    unsafe fn from_napi_value(env: sys::napi_env, napi_val: sys::napi_value) -> napi::Result<Self> {
        // SAFETY: the caller gives a live value of `env` on its JavaScript thread. No JavaScript
        // runs before the copy ends, so nothing frees the memory of the slice.
        let bytes = unsafe { unshared_bytes(env, napi_val) }?;
        Ok(Self(bytes.to_vec()))
    }
}

/// Bytes of JavaScript, borrowed for a call that reads them before it
/// returns. The lifetime is the one of the call: no JavaScript runs while the
/// view lives.
#[derive(Clone, Copy, Debug)]
pub struct JsByteView<'call>(&'call [u8]);

impl JsByteView<'_> {
    pub fn as_slice(&self) -> &[u8] {
        self.0
    }
}

impl TypeName for JsByteView<'_> {
    fn type_name() -> &'static str {
        Uint8Array::type_name()
    }

    fn value_type() -> ValueType {
        Uint8Array::value_type()
    }
}

impl ValidateNapiValue for JsByteView<'_> {
    unsafe fn validate(
        env: sys::napi_env,
        napi_val: sys::napi_value,
    ) -> napi::Result<sys::napi_value> {
        // SAFETY: the caller gives a live value of `env` on its JavaScript thread.
        unsafe { Uint8Array::validate(env, napi_val) }
    }
}

impl FromNapiValue for JsByteView<'_> {
    /// Borrows the bytes of the `Uint8Array` `napi_val`.
    ///
    /// Errors: those of [`JsBytes::from_napi_value`].
    unsafe fn from_napi_value(env: sys::napi_env, napi_val: sys::napi_value) -> napi::Result<Self> {
        // SAFETY: the caller gives a live value of `env` on its JavaScript thread, and the view
        // lives only for the call, while no JavaScript runs.
        Ok(Self(unsafe { unshared_bytes(env, napi_val) }?))
    }
}

/// The bytes of the `Uint8Array` `value`, refused when its memory is a
/// `SharedArrayBuffer`.
///
/// # Safety
///
/// `value` is a live value of `env`, on its JavaScript thread, and the
/// caller reads the slice before any JavaScript runs again: JavaScript can
/// write or free the memory then.
///
/// Errors: `InvalidArg` for a value that is no `Uint8Array`, and
/// [`SHARED_MEMORY_REFUSAL`] for a view of a `SharedArrayBuffer`.
unsafe fn unshared_bytes<'call>(
    env: sys::napi_env,
    value: sys::napi_value,
) -> napi::Result<&'call [u8]> {
    let mut kind = 0;
    let mut length = 0;
    let mut data = ptr::null_mut();
    let mut buffer = ptr::null_mut();
    let mut offset = 0;
    check_status!(
        // SAFETY: `value` is a live value of `env` (the contract), and each
        // out pointer is a live local.
        unsafe {
            sys::napi_get_typedarray_info(
                env,
                value,
                &mut kind,
                &mut length,
                &mut data,
                &mut buffer,
                &mut offset,
            )
        },
        "the value is no typed array"
    )?;
    if kind != sys::TypedarrayType::uint8_array {
        return Err(Error::new(
            Status::InvalidArg,
            format!("expected a Uint8Array, got the typed array of kind {kind}"),
        ));
    }
    let mut plain = false;
    check_status!(
        // SAFETY: `buffer` is the live buffer value that
        // napi_get_typedarray_info gave, and `plain` is a live local.
        unsafe { sys::napi_is_arraybuffer(env, buffer, &mut plain) },
        "the buffer of the Uint8Array cannot be read"
    )?;
    match (plain, length) {
        (false, _) => Err(Error::new(Status::InvalidArg, SHARED_MEMORY_REFUSAL)),
        // Node-API may give no pointer for an empty array.
        (true, 0) => Ok(&[]),
        // SAFETY: Node-API gives `length` bytes at `data` for a `Uint8Array`.
        // The memory is no `SharedArrayBuffer`, so only the JavaScript thread
        // writes it, and no JavaScript runs while the caller reads it (the
        // contract).
        (true, _) => Ok(unsafe { std::slice::from_raw_parts(data.cast::<u8>(), length) }),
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
                    "the answer type {name} holds a {buffer}: use JsBytes"
                );
            }
            open.extend(words(body).map(str::to_owned));
        }
        assert!(seen.contains("NativeCallerCell"), "{seen:?}");
    }

    /// No function of the bridge takes a buffer of JavaScript in another form than `JsBytes`
    /// or `JsByteView`, which refuse a view of a `SharedArrayBuffer`. A signature ends at the
    /// first `)` before its return type or its body.
    #[test]
    fn no_function_takes_a_javascript_buffer_unchecked() {
        let mut files = Vec::new();
        sources(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut files,
        );
        let mut signatures = 0;
        for file in files {
            let text = std::fs::read_to_string(&file).expect("read a source file");
            let shipped = text.split("\nmod tests {").next().unwrap_or_default();
            for item in shipped.split("pub fn ").skip(1) {
                let end = [") ->", ") {", "\n    ) ", "\n) "]
                    .iter()
                    .filter_map(|close| item.find(close))
                    .min()
                    .unwrap_or(item.len());
                let signature = &item[..end];
                signatures += 1;
                for buffer in ["Uint8Array", "Buffer", "Uint8ArraySlice"] {
                    let typed = signature.replace(&format!("\"{buffer}\""), "");
                    assert!(
                        !typed.contains(&format!(": {buffer}")),
                        "{}: a function takes a {buffer}: use JsBytes or JsByteView\n{signature}",
                        file.display()
                    );
                }
            }
        }
        assert!(signatures > 100, "the scan found {signatures} functions");
    }
}
