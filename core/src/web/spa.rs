//! Embedded SPA assets and per-request runtime configuration.

use std::borrow::Cow;
#[cfg(test)]
use std::collections::HashMap;
#[cfg(test)]
use std::sync::Arc;

use include_dir::{include_dir, Dir};
use percent_encoding::percent_decode_str;

use super::trace_link::TraceLink;

static EMBEDDED_UI: Dir<'static> = include_dir!("$CARGO_MANIFEST_DIR/webui-dist");

pub const ASSETS_MISSING_DETAIL: &str = "horsies web UI assets are not built. \
     Run: cd webui && bun install && bun run build, then rebuild horsies-core";

/// The settings of the page. `trace_link` is the link of a task's trace id
/// in the task detail, which `/api/meta` reports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WebUiConfig {
    pub custom_css_url: Option<String>,
    pub trace_link: TraceLink,
}

#[derive(Debug, Clone)]
pub(crate) struct Asset {
    pub bytes: Cow<'static, [u8]>,
    pub content_type: String,
}

pub(crate) trait AssetStore: Send + Sync {
    fn get(&self, path: &str) -> Option<Asset>;
}

pub(crate) struct EmbeddedAssets;

impl AssetStore for EmbeddedAssets {
    fn get(&self, path: &str) -> Option<Asset> {
        let file = EMBEDDED_UI.get_file(path)?;
        Some(Asset {
            bytes: Cow::Borrowed(file.contents()),
            content_type: mime_guess::from_path(path)
                .first_or_octet_stream()
                .essence_str()
                .to_owned(),
        })
    }
}

#[cfg(test)]
pub(crate) struct MemoryAssets {
    files: HashMap<String, Asset>,
}

#[cfg(test)]
impl MemoryAssets {
    pub(crate) fn standard() -> Arc<dyn AssetStore> {
        let mut files = HashMap::new();
        files.insert(
            "index.html".to_owned(),
            Asset {
                bytes: Cow::Borrowed(
                    b"<!doctype html><html><head><title>horsies</title></head><body></body></html>",
                ),
                content_type: "text/html".to_owned(),
            },
        );
        files.insert(
            "assets/app.js".to_owned(),
            Asset {
                bytes: Cow::Borrowed(b"console.log('horsies')"),
                content_type: "text/javascript".to_owned(),
            },
        );
        Arc::new(Self { files })
    }

    pub(crate) fn empty() -> Arc<dyn AssetStore> {
        Arc::new(Self {
            files: HashMap::new(),
        })
    }
}

#[cfg(test)]
impl AssetStore for MemoryAssets {
    fn get(&self, path: &str) -> Option<Asset> {
        self.files.get(path).cloned()
    }
}

pub(crate) fn normalize_base_path(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub(crate) fn base_href(base_path: &str) -> String {
    if base_path == "/" {
        "/".to_owned()
    } else {
        format!("{base_path}/")
    }
}

/// The text with `&`, `"`, `'`, `<` and `>` replaced by character references,
/// safe inside a double-quoted or single-quoted HTML attribute. Pure.
pub(crate) fn escape_html_attribute(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            other => escaped.push(other),
        }
    }
    escaped
}

pub(crate) fn inject(index_html: &str, base_path: &str, custom_css_url: Option<&str>) -> String {
    let base_path = normalize_base_path(base_path);
    let api_base = if base_path == "/" {
        "/api".to_owned()
    } else {
        format!("{base_path}/api")
    };
    let runtime = runtime_config_json(&base_path, &api_base);
    let mut block = format!(
        "<base href=\"{}\"><script>window.__HORSIES_UI__ = {runtime}</script>",
        escape_html_attribute(&base_href(&base_path)),
    );
    if let Some(url) = custom_css_url {
        block.push_str(&format!(
            "<link rel=\"stylesheet\" href=\"{}\">",
            escape_html_attribute(url),
        ));
    }

    if let Some(position) = head_close_position(index_html) {
        let mut injected = String::with_capacity(index_html.len() + block.len());
        injected.push_str(&index_html[..position]);
        injected.push_str(&block);
        injected.push_str(&index_html[position..]);
        injected
    } else {
        format!("{index_html}{block}")
    }
}

/// The runtime config object of the page: `{"basePath": ..., "apiBase": ...}`
/// with each text escaped to ASCII (a character above U+007E is written as
/// `\uXXXX`), so the object is safe inside a `<script>` element. Pure.
pub(crate) fn runtime_config_json(base_path: &str, api_base: &str) -> String {
    format!(
        "{{\"basePath\": {}, \"apiBase\": {}}}",
        ascii_json_text(base_path),
        ascii_json_text(api_base),
    )
}

/// A JSON text literal with `"` and `\\` escaped, the control characters by
/// their short escapes, and every character outside U+0020 to U+007E as
/// `\uXXXX` (lowercase hex, a surrogate pair above U+FFFF). Pure.
pub(crate) fn ascii_json_text(text: &str) -> String {
    let mut written = String::with_capacity(text.len() + 2);
    written.push('"');
    for character in text.chars() {
        match character {
            '"' => written.push_str("\\\""),
            '\\' => written.push_str("\\\\"),
            '\n' => written.push_str("\\n"),
            '\r' => written.push_str("\\r"),
            '\t' => written.push_str("\\t"),
            '\u{08}' => written.push_str("\\b"),
            '\u{0c}' => written.push_str("\\f"),
            '<' | '>' | '&' => written.push_str(&format!("\\u{:04x}", u32::from(character))),
            ' '..='~' => written.push(character),
            other => {
                let mut units = [0_u16; 2];
                for unit in other.encode_utf16(&mut units) {
                    written.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    written.push('"');
    written
}

fn head_close_position(index_html: &str) -> Option<usize> {
    let lower = index_html.to_ascii_lowercase();
    let mut offset = 0;
    while let Some(relative) = lower[offset..].find("</head") {
        let position = offset + relative;
        let suffix = &lower[position + "</head".len()..];
        let whitespace = suffix.len() - suffix.trim_start_matches(char::is_whitespace).len();
        if suffix.as_bytes().get(whitespace) == Some(&b'>') {
            return Some(position);
        }
        offset = position + "</head".len();
    }
    None
}

pub(crate) fn safe_asset_path(request_path: &str) -> Option<String> {
    let raw = request_path.trim_start_matches('/');
    if raw.is_empty() || raw == "index.html" {
        return None;
    }
    let decoded = percent_decode_str(raw).decode_utf8().ok()?;
    if decoded.contains('\\') || decoded.contains('\0') {
        return None;
    }
    if decoded
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return None;
    }
    Some(decoded.into_owned())
}

#[cfg(test)]
mod tests {
    use super::{ascii_json_text, inject, runtime_config_json, safe_asset_path};

    const EMPTY_PAGE: &str = "<html><head></head><body></body></html>";

    #[test]
    fn custom_css_url_is_escaped_in_the_link_attribute() {
        let page = inject(
            EMPTY_PAGE,
            "/",
            Some("/x.css\"><script>alert(1)</script>&a='b"),
        );
        assert!(page.contains(
            "<link rel=\"stylesheet\" href=\"/x.css&quot;&gt;&lt;script&gt;alert(1)&lt;/script&gt;&amp;a=&#39;b\">"
        ));
        assert!(!page.contains("<script>alert(1)"));
    }

    #[test]
    fn mount_path_is_escaped_in_the_base_attribute() {
        let page = inject(EMPTY_PAGE, "/a\"b>c", None);
        assert!(page.contains("<base href=\"/a&quot;b&gt;c/\">"));
        assert!(!page.contains("<base href=\"/a\""));
    }

    #[test]
    fn normal_url_and_mount_path_are_unchanged() {
        let page = inject(
            EMPTY_PAGE,
            "/horsies/ui",
            Some("https://cdn.example.com/a-b.css?v=1"),
        );
        assert!(page.contains("<base href=\"/horsies/ui/\">"));
        assert!(
            page.contains("<link rel=\"stylesheet\" href=\"https://cdn.example.com/a-b.css?v=1\">")
        );
    }

    #[test]
    fn a_custom_stylesheet_link_follows_the_config_and_comes_before_the_closing_head_tag() {
        let page = inject(EMPTY_PAGE, "/", Some("/brand/override.css"));
        let config_at = page
            .find("window.__HORSIES_UI__")
            .expect("the config is injected");
        let link_at = page.find("override.css").expect("the link is injected");
        let head_close_at = page.find("</head>").expect("the page keeps its head");
        assert!(config_at < link_at, "{page}");
        assert!(link_at < head_close_at, "{page}");
    }

    #[test]
    fn no_custom_css_means_no_extra_stylesheet() {
        let page = inject(EMPTY_PAGE, "/", None);

        assert!(!page.contains("<link"), "{page}");
        assert!(!page.contains("stylesheet"), "{page}");
        assert!(page.contains("<base href=\"/\">"), "{page}");
        assert!(page.contains("window.__HORSIES_UI__"), "{page}");
        let with_css = inject(EMPTY_PAGE, "/", Some("/a.css"));
        assert!(with_css.contains("<link rel=\"stylesheet\" href=\"/a.css\">"));
    }

    #[test]
    fn the_runtime_config_is_the_text_that_json_dumps_gives() {
        assert_eq!(
            runtime_config_json("/ops", "/ops/api"),
            r#"{"basePath": "/ops", "apiBase": "/ops/api"}"#
        );
        assert_eq!(
            runtime_config_json("/", "/api"),
            r#"{"basePath": "/", "apiBase": "/api"}"#
        );
    }

    #[test]
    fn a_text_is_written_in_ascii_so_that_it_is_safe_inside_a_script_element() {
        assert_eq!(ascii_json_text("a\"b\\c"), r#""a\"b\\c""#);
        assert_eq!(ascii_json_text("\n\r\t\u{8}\u{c}"), r#""\n\r\t\b\f""#);
        assert_eq!(ascii_json_text("</script>"), r#""\u003c/script\u003e""#);
        assert_eq!(ascii_json_text("\u{e9}"), r#""\u00e9""#);
        assert_eq!(ascii_json_text("\u{1f600}"), r#""\ud83d\ude00""#);
        assert_eq!(ascii_json_text("\u{1}"), r#""\u0001""#);
    }

    #[test]
    fn an_asset_resolves_only_to_a_built_file_inside_the_tree() {
        assert_eq!(
            safe_asset_path("/assets/app.js").as_deref(),
            Some("assets/app.js")
        );
        assert_eq!(
            safe_asset_path("/assets/a%20b.js").as_deref(),
            Some("assets/a b.js")
        );
        for refused in [
            "",
            "/",
            "/index.html",
            "/assets/../x",
            "/../x",
            "/assets/./x",
            "/assets//x",
            "/assets/",
            "/assets/%2e%2e/x",
            "/assets/%2E%2E%2Fx",
            "/assets/..%2fx",
            "/assets/%5Cx",
            "/assets\\x",
            "/assets/x%00",
            "/assets/%ff",
        ] {
            assert_eq!(safe_asset_path(refused), None, "{refused:?}");
        }
    }
}
