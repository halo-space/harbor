use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use serde_json::{Map, Value};

use super::config::Kind;

static CSS_URL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"url\(\s*['\"]?([^'\")]+)['\"]?\s*\)"#).expect("valid CSS URL regex")
});
static MEDIA_URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)https?://[^\s"'<>\\)]+"#).expect("valid media URL regex"));

const IMAGE_EXTENSIONS: &[&str] = &["jpg", "jpeg", "png", "webp", "gif", "bmp", "svg", "avif"];
const VIDEO_EXTENSIONS: &[&str] = &["mp4", "webm", "mov", "m4v", "m3u8", "avi", "mkv"];
const AUDIO_EXTENSIONS: &[&str] = &["mp3", "wav", "aac", "m4a", "ogg", "flac"];

pub(crate) fn normalize(value: Value, kind: Kind, base_url: &str) -> Value {
    if kind == Kind::Text {
        return value;
    }

    let mut media = normalize_value(&value, kind, base_url);
    let mut seen = HashSet::new();
    media.retain(|value| {
        value
            .get("url")
            .and_then(Value::as_str)
            .is_some_and(|url| seen.insert(url.to_string()))
    });
    Value::Array(media)
}

fn normalize_value(value: &Value, kind: Kind, base_url: &str) -> Vec<Value> {
    match value {
        Value::Array(values) => values
            .iter()
            .flat_map(|value| normalize_value(value, kind, base_url))
            .collect(),
        Value::String(value) => media_in_text(value, None, kind, base_url),
        Value::Object(value) => normalize_map(value, kind, base_url),
        Value::Null | Value::Bool(_) | Value::Number(_) => Vec::new(),
    }
}

fn normalize_map(value: &Map<String, Value>, kind: Kind, base_url: &str) -> Vec<Value> {
    let attrs = value.get("attrs").and_then(Value::as_object);
    let source = attrs.unwrap_or(value);
    let metadata = Metadata::new(value, attrs);
    let urls = urls_in_attributes(source, kind);

    if urls.is_empty() {
        if matches!(kind, Kind::Video | Kind::Audio)
            && let Some(html) = value.get("html").and_then(Value::as_str)
        {
            let media = urls_in_html(html)
                .into_iter()
                .filter_map(|src| from_url(&src, Some(&metadata), kind, base_url))
                .collect::<Vec<_>>();
            if !media.is_empty() {
                return media;
            }
        }

        return ["html", "text"]
            .into_iter()
            .filter_map(|name| value.get(name).and_then(Value::as_str))
            .flat_map(|value| media_in_text(value, Some(&metadata), kind, base_url))
            .collect();
    }

    urls.into_iter()
        .filter_map(|src| from_url(&src, Some(&metadata), kind, base_url))
        .collect()
}

fn urls_in_html(html: &str) -> Vec<String> {
    let soup = scrape_core::Soup::parse(html);
    soup.select("source[src]")
        .expect("valid source selector")
        .into_iter()
        .filter_map(|element| element.get("src").map(str::to_owned))
        .collect()
}

fn urls_in_attributes(value: &Map<String, Value>, kind: Kind) -> Vec<String> {
    let names: &[&str] = match kind {
        Kind::Image => &[
            "src",
            "url",
            "href",
            "data-src",
            "data-original",
            "data-lazy-src",
            "srcset",
            "poster",
        ],
        Kind::Video | Kind::Audio => &["src", "url", "href", "data-src", "data-original"],
        Kind::Text => &[],
    };
    for name in names {
        if let Some(value) = value.get(*name).and_then(Value::as_str) {
            if *name == "srcset" {
                return value
                    .split(',')
                    .filter_map(|item| item.split_whitespace().next())
                    .filter(|item| !item.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
            }
            if !value.trim().is_empty() {
                return vec![value.to_string()];
            }
        }
    }
    Vec::new()
}

fn media_in_text(
    value: &str,
    metadata: Option<&Metadata>,
    kind: Kind,
    base_url: &str,
) -> Vec<Value> {
    let value = value.trim();
    if value.is_empty() {
        return Vec::new();
    }
    let parse = |src: &str| from_url(src, metadata, kind, base_url);
    // A standalone link can contain parentheses, file-like directory names and signed queries.
    if !value.contains(char::is_whitespace)
        && !value.contains(['<', '>', '"'])
        && (value.starts_with('/')
            || value.split_once("://").is_some_and(|(scheme, _)| {
                scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
            }))
    {
        return parse(value).into_iter().collect();
    }

    let mut css = CSS_URL.captures_iter(value).peekable();
    if css.peek().is_some() {
        return css
            .filter_map(|captures| parse(captures.get(1)?.as_str()))
            .collect();
    }

    let mut links = MEDIA_URL.find_iter(value).peekable();
    if links.peek().is_none() {
        return parse(value).into_iter().collect();
    }
    links
        .filter_map(|link| parse(link.as_str().trim_end_matches(['.', ',', ';', '。', '，'])))
        .filter(|media| media["ext"] != "")
        .collect()
}

fn from_url(src: &str, metadata: Option<&Metadata>, kind: Kind, base_url: &str) -> Option<Value> {
    let base_url = url::Url::parse(base_url).ok()?;
    let src = src.trim();
    let mut url = base_url.join(src).ok()?;
    if !matches!(url.scheme(), "http" | "https") || !url.has_host() {
        return None;
    }
    url.set_fragment(None);
    let ext = extension(&url);
    if !ext.is_empty() && !extensions(kind).contains(&ext.as_str()) {
        return None;
    }
    let url = url.to_string();
    let metadata = metadata.cloned().unwrap_or_default();
    Some(serde_json::json!({
        "name": metadata.name,
        "url": url,
        "src": src,
        "width": metadata.width,
        "height": metadata.height,
        "size": metadata.size,
        "ext": ext,
        "alt": metadata.alt,
    }))
}

fn extension(url: &url::Url) -> String {
    url.path_segments()
        .and_then(Iterator::last)
        .and_then(|name| name.rsplit_once('.').map(|(_, ext)| ext))
        .map(|ext| ext.split_once('!').map_or(ext, |(ext, _)| ext))
        .filter(|ext| !ext.is_empty())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default()
}

fn extensions(kind: Kind) -> &'static [&'static str] {
    match kind {
        Kind::Image => IMAGE_EXTENSIONS,
        Kind::Video => VIDEO_EXTENSIONS,
        Kind::Audio => AUDIO_EXTENSIONS,
        Kind::Text => &[],
    }
}

#[derive(Clone, Default)]
struct Metadata {
    name: String,
    width: i64,
    height: i64,
    size: i64,
    alt: String,
}

impl Metadata {
    fn new(value: &Map<String, Value>, attrs: Option<&Map<String, Value>>) -> Self {
        let source = attrs.unwrap_or(value);
        Self {
            name: read_text(value.get("name")),
            width: read_integer(source.get("width").or_else(|| value.get("width"))),
            height: read_integer(source.get("height").or_else(|| value.get("height"))),
            size: read_integer(source.get("size").or_else(|| value.get("size"))),
            alt: read_text(
                source
                    .get("alt")
                    .or_else(|| source.get("title"))
                    .or_else(|| value.get("alt")),
            ),
        }
    }
}

fn read_text(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn read_integer(value: Option<&Value>) -> i64 {
    value
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
        })
        .filter(|value| *value >= 0)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_node_attributes_into_fixed_media_object() {
        let value = serde_json::json!({
            "html": "<img src=\"../cover.JPG#preview\" width=\"800\" alt=\"Cover\">",
            "text": "",
            "attrs": {
                "src": "../cover.JPG#preview",
                "width": "800",
                "alt": "Cover"
            }
        });

        let normalized = normalize(value, Kind::Image, "https://example.com/books/1");

        assert_eq!(normalized[0]["name"], "");
        assert_eq!(normalized[0]["url"], "https://example.com/cover.JPG");
        assert_eq!(normalized[0]["src"], "../cover.JPG#preview");
        assert_eq!(normalized[0]["width"], 800);
        assert_eq!(normalized[0]["height"], 0);
        assert_eq!(normalized[0]["size"], 0);
        assert_eq!(normalized[0]["ext"], "jpg");
        assert_eq!(normalized[0]["alt"], "Cover");
    }

    #[test]
    fn expands_srcset_filters_type_mismatches_and_deduplicates() {
        let value = serde_json::json!([
            {"attrs": {"srcset": "/a.jpg 1x, /a@2x.jpg 2x"}},
            "/a.jpg",
            "/movie.mp4"
        ]);

        let normalized = normalize(value, Kind::Image, "https://example.com/article");

        assert_eq!(normalized.as_array().unwrap().len(), 2);
        assert_eq!(normalized[0]["src"], "/a.jpg");
        assert_eq!(normalized[1]["src"], "/a@2x.jpg");
    }

    #[test]
    fn keeps_complete_media_links_and_uses_the_final_file_extension() {
        for (kind, src, ext) in [
            (
                Kind::Image,
                "https://cdn.example.com/album.jpg/2026/front.png?size=500",
                "png",
            ),
            (
                Kind::Image,
                "https://cdn.example.com/img.jpg!small?q=1",
                "jpg",
            ),
            (
                Kind::Image,
                "https://cdn.example.com/cover.JPG#origin",
                "jpg",
            ),
            (
                Kind::Video,
                "https://cdn.example.com/movie.mp4/main.m3u8?file=x.mp4#play",
                "m3u8",
            ),
            (
                Kind::Audio,
                "https://cdn.example.com/a.mp3/live(1).flac?part=2",
                "flac",
            ),
        ] {
            let media = normalize(Value::from(src), kind, "https://example.com/");
            assert_eq!(media[0]["src"], src);
            assert_eq!(media[0]["url"], src.split('#').next().unwrap());
            assert_eq!(media[0]["ext"], ext);
        }
    }

    #[test]
    fn embedded_media_links_use_the_whole_path_and_filter_other_types() {
        let src = "https://example.com/album.jpg/cover.png?sig=a%2Fb#preview";
        let text = format!("image {src} and video https://example.com/dir.jpg/movie.mp4");
        let media = normalize(Value::String(text), Kind::Image, "https://example.com/");
        assert_eq!(media.as_array().unwrap().len(), 1);
        assert_eq!(media[0]["src"], src);
        assert_eq!(media[0]["ext"], "png");
    }

    #[test]
    fn extracts_media_urls_from_text_and_css() {
        let value = serde_json::json!([
            "background-image: url('../cover.webp')",
            "first https://cdn.example.com/a.JPG then https://cdn.example.com/b.png"
        ]);

        let normalized = normalize(value, Kind::Image, "https://example.com/css/main.css");

        assert_eq!(normalized.as_array().unwrap().len(), 3);
        assert_eq!(normalized[0]["src"], "../cover.webp");
    }

    #[test]
    fn empty_or_invalid_media_becomes_empty_array() {
        let value = serde_json::json!([
            null,
            1,
            "mailto:test@example.com",
            "/file.pdf",
            "background-image: url('data:image/png;base64,AAAA')",
            "https://cdn.example.com/archive.jpg/file.pdf",
        ]);

        assert_eq!(
            normalize(value, Kind::Image, "https://example.com/article"),
            serde_json::json!([])
        );
    }

    #[test]
    fn extracts_relative_video_sources_from_element_html() {
        let value = serde_json::json!({
            "html": "<video poster=\"/cover.jpg\"><source src=\"../movie.MP4\"></video>",
            "text": "",
            "attrs": {"poster": "/cover.jpg"}
        });

        let normalized = normalize(value, Kind::Video, "https://example.com/videos/1");

        assert_eq!(normalized.as_array().unwrap().len(), 1);
        assert_eq!(normalized[0]["src"], "../movie.MP4");
        assert_eq!(normalized[0]["ext"], "mp4");
    }

    #[test]
    fn audio_uses_its_own_extensions_and_rejects_other_media_types() {
        let value = serde_json::json!(["/track.flac", "/movie.mp4", "/cover.jpg"]);

        let normalized = normalize(value, Kind::Audio, "https://example.com/article");

        assert_eq!(normalized.as_array().unwrap().len(), 1);
        assert_eq!(normalized[0]["src"], "/track.flac");
        assert_eq!(normalized[0]["ext"], "flac");
    }
}
