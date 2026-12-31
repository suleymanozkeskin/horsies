//! Embedded SPA assets and per-request runtime configuration.

use std::borrow::Cow;
#[cfg(test)]
use std::collections::HashMap;
#[cfg(test)]
use std::sync::Arc;

use include_dir::{include_dir, Dir};
use percent_encoding::percent_decode_str;

use super::page_policy::StyleNonce;
use super::style_sheet::StyleSheetUrl;
use super::trace_link::TraceLink;

static EMBEDDED_UI: Dir<'static> = include_dir!("$CARGO_MANIFEST_DIR/webui-dist");

/// The name of the element that holds the runtime config. `webui/src/lib/config.ts` reads it.
const PAGE_CONFIG_NAME: &str = "__PERENNIAL_UI__";

pub const ASSETS_MISSING_DETAIL: &str = "Perennial web UI assets are not built. \
     Run: cd webui && bun install && bun run build, then rebuild perennial-core";

/// The settings of the page. `trace_link` is the link of a task's trace id
/// in the task detail, which `/api/meta` reports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WebUiConfig {
    pub custom_css_url: Option<StyleSheetUrl>,
    pub trace_link: TraceLink,
}

#[derive(Debug, Clone)]
pub(crate) struct Asset {
    pub bytes: Cow<'static, [u8]>,
    pub content_type: Cow<'static, str>,
}

pub(crate) trait AssetStore: Send + Sync {
    fn get(&self, path: &str) -> Option<Asset>;
}

pub(crate) struct EmbeddedAssets;

impl AssetStore for EmbeddedAssets {
    fn get(&self, path: &str) -> Option<Asset> {
        let file = EMBEDDED_UI.get_file(path)?;
        let content_type = mime_guess::from_path(path)
            .first_raw()
            .unwrap_or("application/octet-stream");
        Some(Asset {
            bytes: Cow::Borrowed(file.contents()),
            content_type: Cow::Borrowed(content_type),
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
                    b"<!doctype html><html><head><title>perennial</title></head><body></body></html>",
                ),
                content_type: Cow::Borrowed("text/html"),
            },
        );
        files.insert(
            "assets/app.js".to_owned(),
            Asset {
                bytes: Cow::Borrowed(b"console.log('perennial')"),
                content_type: Cow::Borrowed("text/javascript"),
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

/// The page with its base element first in `<head>`, so that every relative
/// reference of the page (the `./assets/` script and style) resolves against
/// the base; the runtime config and the custom stylesheet link come last in
/// `<head>`. A page with no `<head>` element gets the three at its end. Pure.
pub(crate) fn inject(
    index_html: &str,
    base_path: &str,
    nonce: &StyleNonce,
    style_sheet: Option<&StyleSheetUrl>,
) -> String {
    let base_path = normalize_base_path(base_path);
    let api_base = if base_path == "/" {
        "/api".to_owned()
    } else {
        format!("{base_path}/api")
    };
    let runtime = runtime_config_json(&base_path, &api_base, nonce);
    let base = format!(
        "<base href=\"{}\">",
        escape_html_attribute(&base_href(&base_path)),
    );
    // An element and no script: the content policy of the page runs no script in the page text.
    let mut block = format!(
        "<meta name=\"{PAGE_CONFIG_NAME}\" content=\"{}\">",
        escape_html_attribute(&runtime),
    );
    if let Some(url) = style_sheet {
        block.push_str(&format!(
            "<link rel=\"stylesheet\" href=\"{}\">",
            escape_html_attribute(url.as_str()),
        ));
    }

    match head_positions(index_html) {
        HeadPositions::Found { opened, closing } => {
            let mut injected = String::with_capacity(index_html.len() + base.len() + block.len());
            injected.push_str(&index_html[..opened]);
            injected.push_str(&base);
            injected.push_str(&index_html[opened..closing]);
            injected.push_str(&block);
            injected.push_str(&index_html[closing..]);
            injected
        }
        HeadPositions::NoHead => format!("{index_html}{base}{block}"),
    }
}

/// The runtime config object of the page:
/// `{"basePath": ..., "apiBase": ..., "styleNonce": ...}`, with each text escaped to ASCII (a character above U+007E is written as
/// `\uXXXX`). Pure.
pub(crate) fn runtime_config_json(base_path: &str, api_base: &str, nonce: &StyleNonce) -> String {
    format!(
        "{{\"basePath\": {}, \"apiBase\": {}, \"styleNonce\": {}}}",
        ascii_json_text(base_path),
        ascii_json_text(api_base),
        ascii_json_text(nonce.as_str()),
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

/// Where the `<head>` element of a page is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadPositions {
    /// `opened` is the offset just after the opening tag, `closing` the
    /// offset of the closing tag; `opened` is not above `closing`.
    Found { opened: usize, closing: usize },
    /// The page has no opening tag of a head followed by a closing tag.
    NoHead,
}

/// The positions of the first `<head ...>` opening tag and of the closing
/// tag that follows it. The tag names are read without regard to case; a
/// `<header>` element is not a head. Pure.
fn head_positions(index_html: &str) -> HeadPositions {
    let lower = index_html.to_ascii_lowercase();
    let Some(opened) = head_open_end(&lower) else {
        return HeadPositions::NoHead;
    };
    match head_close_position(&lower[opened..]) {
        Some(relative) => HeadPositions::Found {
            opened,
            closing: opened + relative,
        },
        None => HeadPositions::NoHead,
    }
}

/// The offset just after the first `<head` opening tag of `lower` (a page in
/// lower case), or none. The name must end at whitespace, `/` or `>`. Pure.
fn head_open_end(lower: &str) -> Option<usize> {
    let mut offset = 0;
    while let Some(relative) = lower[offset..].find("<head") {
        let name_end = offset + relative + "<head".len();
        let ends_name = matches!(
            lower.as_bytes().get(name_end),
            Some(b'>' | b'/' | b' ' | b'\t' | b'\n' | b'\r' | b'\x0c')
        );
        if ends_name {
            let close = lower[name_end..].find('>')?;
            return Some(name_end + close + 1);
        }
        offset = name_end;
    }
    None
}

/// The offset of the first `</head>` of `lower` (a page in lower case), or
/// none. Pure.
fn head_close_position(lower: &str) -> Option<usize> {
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
    let decoded = percent_decode_str(raw).decode_utf8().ok()?;
    // The page index is served with its config only, however the request writes its name.
    if decoded.is_empty() || decoded == "index.html" {
        return None;
    }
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
    use super::{
        ascii_json_text, inject, runtime_config_json, safe_asset_path, StyleNonce, StyleSheetUrl,
    };

    const EMPTY_PAGE: &str = "<html><head></head><body></body></html>";

    /// The page that a build of the web UI writes: the script and the style
    /// are named in `<head>` as `./assets/...`.
    const BUILT_PAGE: &str = "<!doctype html><html lang=\"en\"><head><meta charset=\"UTF-8\" />\
        <script type=\"module\" crossorigin src=\"./assets/index-1a2b.js\"></script>\
        <link rel=\"stylesheet\" crossorigin href=\"./assets/index-3c4d.css\">\
        </head><body><div id=\"root\"></div></body></html>";

    /// The page of one answer, with a style sheet of the app or none.
    fn page_of(index_html: &str, base_path: &str, style_sheet: Option<&str>) -> String {
        let style_sheet = style_sheet.map(|url| StyleSheetUrl::parse(url).expect("a URL"));
        inject(
            index_html,
            base_path,
            &StyleNonce::new(),
            style_sheet.as_ref(),
        )
    }

    #[test]
    fn the_base_element_comes_before_every_reference_to_an_asset() {
        for (base_path, custom_css) in [("/", None), ("/ops", Some("/brand.css"))] {
            let page = page_of(BUILT_PAGE, base_path, custom_css);
            let base_at = page.find("<base href=").expect("the base is injected");
            let first_asset_at = page.find("./assets/").expect("the page names its assets");
            let head_open_at = page.find("<head>").expect("the page keeps its head");
            assert_eq!(base_at, head_open_at + "<head>".len(), "{page}");
            assert!(base_at < first_asset_at, "{page}");
        }
    }

    #[test]
    fn the_config_and_the_link_stay_last_in_the_head_after_the_assets() {
        let page = page_of(BUILT_PAGE, "/", Some("/brand.css"));
        let last_asset_at = page.rfind("./assets/").expect("the page names its assets");
        let config_at = page
            .find("<meta name=\"__PERENNIAL_UI__\"")
            .expect("the config");
        let link_at = page.find("/brand.css").expect("the link");
        let head_close_at = page.find("</head>").expect("the page keeps its head");
        assert!(last_asset_at < config_at && config_at < link_at, "{page}");
        assert!(link_at < head_close_at, "{page}");
    }

    #[test]
    fn a_head_tag_with_attributes_and_capitals_gets_the_base_after_its_opening_tag() {
        let page = page_of(
            "<HTML><HEAD lang=\"en\"><script src=\"./assets/a.js\"></script></HEAD></HTML>",
            "/",
            None,
        );
        assert!(
            page.starts_with("<HTML><HEAD lang=\"en\"><base href=\"/\"><script src="),
            "{page}"
        );
    }

    #[test]
    fn a_header_element_is_not_the_head_and_a_page_without_a_head_gets_everything_at_its_end() {
        let page = page_of("<header>top</header>", "/", None);
        assert!(
            page.starts_with("<header>top</header><base href=\"/\"><meta name="),
            "{page}"
        );
    }

    #[test]
    fn custom_css_url_is_escaped_in_the_link_attribute() {
        let page = page_of(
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
        let page = page_of(EMPTY_PAGE, "/a\"b>c", None);
        assert!(page.contains("<base href=\"/a&quot;b&gt;c/\">"));
        assert!(!page.contains("<base href=\"/a\""));
    }

    #[test]
    fn normal_url_and_mount_path_are_unchanged() {
        let page = page_of(
            EMPTY_PAGE,
            "/perennial/ui",
            Some("https://cdn.example.com/a-b.css?v=1"),
        );
        assert!(page.contains("<base href=\"/perennial/ui/\">"));
        assert!(
            page.contains("<link rel=\"stylesheet\" href=\"https://cdn.example.com/a-b.css?v=1\">")
        );
    }

    #[test]
    fn a_custom_stylesheet_link_follows_the_config_and_comes_before_the_closing_head_tag() {
        let page = page_of(EMPTY_PAGE, "/", Some("/brand/override.css"));
        let config_at = page
            .find("<meta name=\"__PERENNIAL_UI__\"")
            .expect("the config is injected");
        let link_at = page.find("override.css").expect("the link is injected");
        let head_close_at = page.find("</head>").expect("the page keeps its head");
        assert!(config_at < link_at, "{page}");
        assert!(link_at < head_close_at, "{page}");
    }

    #[test]
    fn no_custom_css_means_no_extra_stylesheet() {
        let page = page_of(EMPTY_PAGE, "/", None);

        assert!(!page.contains("<link"), "{page}");
        assert!(!page.contains("stylesheet"), "{page}");
        assert!(page.contains("<base href=\"/\">"), "{page}");
        assert!(page.contains("<meta name=\"__PERENNIAL_UI__\""), "{page}");
        let with_css = page_of(EMPTY_PAGE, "/", Some("/a.css"));
        assert!(with_css.contains("<link rel=\"stylesheet\" href=\"/a.css\">"));
    }

    #[test]
    fn the_runtime_config_is_the_text_that_json_dumps_gives() {
        let nonce = StyleNonce::new();
        let expected = format!(
            r#"{{"basePath": "/ops", "apiBase": "/ops/api", "styleNonce": "{}"}}"#,
            nonce.as_str(),
        );
        assert_eq!(runtime_config_json("/ops", "/ops/api", &nonce), expected);
    }

    #[test]
    fn a_text_is_written_in_ascii() {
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
            "/index%2ehtml",
            "/%69ndex.html",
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
