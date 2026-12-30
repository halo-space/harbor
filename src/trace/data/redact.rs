use std::collections::{BTreeSet, HashSet};
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

use crate::net;

const MASK: &str = "****";
const MAX_BODY: usize = 1024 * 1024;
const PREVIEW: usize = 2 * 1024;

// A request's Tx events may run on other tasks. Retain only its own known credentials.
pub(super) struct Redactor {
    extra: BTreeSet<String>,
    secrets: HashSet<String>,
}

impl Redactor {
    pub(super) fn new(extra: BTreeSet<String>) -> Self {
        Self {
            extra,
            secrets: HashSet::new(),
        }
    }

    fn sensitive(&self, name: &str) -> bool {
        let lower = name.to_lowercase();
        let key = lower.replace(['-', '_', '.'], "");
        self.extra.contains(&lower)
            || [
                "password",
                "passwd",
                "pwd",
                "secret",
                "cookie",
                "authorization",
                "token",
                "apikey",
                "sessionid",
                "credential",
                "accesskey",
                "privatekey",
                "signature",
            ]
            .iter()
            .any(|part| key.contains(part))
    }

    fn remember(&mut self, value: &str) {
        if !value.is_empty() && !self.secrets.contains(value) {
            self.secrets.insert(value.to_owned());
        }
    }

    fn mask(&mut self, name: &str, value: &str) -> String {
        self.remember(value);
        let key = name.to_ascii_lowercase().replace(['-', '_'], "");
        let bearer = value
            .get(..7)
            .is_some_and(|s| s.eq_ignore_ascii_case("bearer "));
        let token = if bearer { &value[7..] } else { value };
        self.remember(token);
        if key == "cookie" || key == "setcookie" {
            // Set-Cookie carries one cookie. Path=/ and Domain are attributes, not secrets.
            let value = if key == "setcookie" {
                value.split(';').next().unwrap_or_default()
            } else {
                value
            };
            return value
                .split(';')
                .filter_map(|pair| {
                    let (name, value) = pair.trim().split_once('=')?;
                    self.remember(value);
                    Some(format!("{name}={MASK}"))
                })
                .collect::<Vec<_>>()
                .join("; ");
        }
        if key.contains("authorization") && !bearer {
            if let Some((_, secret)) = value.split_once(' ') {
                self.remember(secret);
            }
            return MASK.into();
        }
        if (key.ends_with("token")
            || key.ends_with("apikey")
            || (bearer && key.contains("authorization")))
            && !key.contains("password")
            && !key.contains("secret")
            && token.len() >= 16
            && token.is_ascii()
        {
            return format!(
                "{}{}****{}",
                if bearer { "Bearer " } else { "" },
                &token[..4],
                &token[token.len() - 4..]
            );
        }
        MASK.into()
    }

    pub(super) fn plain(&self, text: &str) -> String {
        let mut clean = text.to_owned();
        for secret in &self.secrets {
            if clean.contains(secret) {
                clean = clean.replace(secret, MASK);
            }
        }
        clean
    }

    pub(super) fn url(&mut self, raw: &str) -> String {
        let Ok(mut url) = url::Url::parse(raw) else {
            return MASK.into();
        };
        if !url.username().is_empty() || url.password().is_some() {
            return MASK.into();
        }
        url.set_fragment(None);
        if url.query().is_some() {
            let pairs: Vec<_> = url
                .query_pairs()
                .map(|(k, v)| {
                    let value = if self.sensitive(&k) {
                        self.mask(&k, &v)
                    } else {
                        self.plain(&v)
                    };
                    (k.into_owned(), value)
                })
                .collect();
            url.query_pairs_mut().clear().extend_pairs(pairs);
        }
        self.plain(url.as_str())
    }

    fn visit(&mut self, name: &str, value: &mut Value) {
        if self.sensitive(name) {
            let masked = match value {
                Value::String(s) => self.mask(name, s),
                _ => {
                    self.remember_tree(value);
                    MASK.into()
                }
            };
            *value = Value::String(masked);
            return;
        }
        match value {
            Value::Object(map) => {
                for (k, v) in map {
                    self.visit(k, v);
                }
            }
            Value::Array(list) => {
                for v in list {
                    self.visit("", v);
                }
            }
            Value::String(s) if s.starts_with("https://") || s.starts_with("http://") => {
                *s = self.url(s)
            }
            Value::String(s) if self.suspicious(s) => *s = MASK.into(),
            Value::String(s) => *s = self.plain(s),
            _ => (),
        }
    }

    fn remember_tree(&mut self, value: &Value) {
        match value {
            Value::String(s) => self.remember(s),
            Value::Array(a) => {
                for v in a {
                    self.remember_tree(v);
                }
            }
            Value::Object(o) => {
                for v in o.values() {
                    self.remember_tree(v);
                }
            }
            _ => (),
        }
    }

    pub(super) fn json(&mut self, name: &str, mut value: Value) -> String {
        self.visit(name, &mut value);
        self.plain(&value.to_string())
    }

    pub(super) fn headers(&mut self, headers: &net::Headers, cookies: &net::Cookies) -> String {
        let mut values = Vec::new();
        for (name, value) in headers.iter() {
            let Ok(v) = value.to_str() else { continue };
            let name = name.as_str();
            let clean = if self.sensitive(name) || value.is_sensitive() {
                self.mask(name, v)
            } else if self.suspicious(v) {
                MASK.into()
            } else {
                self.plain(v)
            };
            values.push((name, clean));
        }
        for (name, value) in cookies.pairs() {
            self.remember(value);
            values.push(("cookie", format!("{name}={MASK}")));
        }
        self.plain(&serde_json::to_string(&values).unwrap_or_default())
    }

    fn suspicious(&self, s: &str) -> bool {
        static CREDENTIAL: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(concat!(
                r#"(?i)\b(?:basic|bearer)\s+\S+|\beyJ[\w-]+\.[\w-]+\.[\w-]+"#,
                r#"|(?:password|passwd|pwd|secret|cookie|authorization|token|api[-_]?key|"#,
                r#"session[-_]?id|signature|credential|access[-_]?key|private[-_]?key)\b\s*["']?\s*[:=]"#,
            )).unwrap()
        });
        // Complete input/meta tags are removed by body(). Do not emit a remaining
        // credential control, including a truncated tag or HTML embedded in a field.
        static CONTROL: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r#"(?i)<(?:input|meta|textarea)\b[^<>]*"#).unwrap());
        CREDENTIAL.is_match(s)
            || CONTROL.find_iter(s).any(|tag| self.sensitive(tag.as_str()))
            || (!self.extra.is_empty() && {
                let lower = s.to_lowercase();
                self.extra.iter().any(|k| lower.contains(k))
            })
    }

    pub(super) fn body(&mut self, text: &str, media: &str, bytes: usize) -> Option<(String, bool)> {
        if text.contains(['\0', '\u{fffd}']) {
            return None;
        }
        let text_start = text.trim_start();
        let mut clean = if media.contains("json") || text_start.starts_with(['{', '[']) {
            let mut value: Value = serde_json::from_str(text).ok()?;
            let before = value.to_string();
            self.visit("", &mut value);
            let after = value.to_string();
            if before == after {
                self.plain(text)
            } else {
                self.plain(&after)
            }
        } else if media == "application/x-www-form-urlencoded" {
            let mut pairs = url::form_urlencoded::Serializer::new(String::new());
            for (name, value) in url::form_urlencoded::parse(text.as_bytes()) {
                let v = if self.sensitive(&name) {
                    self.mask(&name, &value)
                } else {
                    self.plain(&value)
                };
                pairs.append_pair(&name, &v);
            }
            self.plain(&pairs.finish())
        } else {
            if !media.is_empty() && !media.starts_with("text/") && !media.ends_with("xml") {
                return None;
            }
            // A partial HTML document can contain unterminated attributes. Omit rather than guess.
            static INPUT: LazyLock<Regex> = LazyLock::new(|| {
                Regex::new(r#"(?is)<(?:input|meta)\b(?:[^"'<>]|"[^"]*"|'[^']*')*>"#).unwrap()
            });
            static ATTR: LazyLock<Regex> = LazyLock::new(|| {
                Regex::new(r#"(?i)\b(?:value|content)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))"#)
                    .unwrap()
            });
            let html = INPUT.replace_all(text, |caps: &regex::Captures<'_>| {
                let tag = &caps[0];
                if self.sensitive(tag) || self.extra.iter().any(|k| tag.to_lowercase().contains(k))
                {
                    for attr in ATTR.captures_iter(tag) {
                        if let Some(v) = attr.iter().skip(1).flatten().next() {
                            self.remember(v.as_str());
                        }
                    }
                    MASK.to_string()
                } else {
                    tag.to_owned()
                }
            });
            let safe = self.plain(&html);
            if self.suspicious(&safe) {
                return None;
            }
            safe
        };
        let truncated = bytes > MAX_BODY && clean.len() > PREVIEW;
        if truncated {
            clean.truncate(clean.floor_char_boundary(PREVIEW));
        }
        Some((clean, truncated))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn policy() -> Redactor {
        Redactor::new(BTreeSet::from(["session_ticket".to_owned()]))
    }

    #[test]
    fn hides_nested_credentials_and_copies_in_business_outputs() {
        let mut r = policy();
        let body = json!({"user":{"password":"my-password","tokens":[{"access_token":"sensitive-value"}]},
            "session_ticket":"private","Api-Key":"1234567890123456","price":0,"valid":false});
        let result = r.json("", body.clone());
        let clean: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(clean["user"]["password"], MASK);
        assert_eq!(clean["Api-Key"], "1234****3456");
        assert_eq!(clean["price"], 0);
        assert_eq!(clean["valid"], false);
        assert_eq!(body["session_ticket"], "private");
        for secret in [
            "my-password",
            "private",
            "sensitive-value",
            "1234567890123456",
        ] {
            assert!(!result.contains(secret));
            assert_eq!(r.json("title", json!(secret)), r#""****""#);
        }
    }

    #[test]
    fn headers_urls_and_forms_do_not_expose_raw_credentials() {
        let mut r = policy();
        let mut headers = net::Headers::new();
        headers
            .try_set("authorization", "Bearer 1234567890123456")
            .unwrap();
        headers
            .try_set("cookie", "sid=firstsecret; user=secondsecret")
            .unwrap();
        headers
            .try_set(
                "set-cookie",
                "auth=serversecret; Path=/; Domain=example.com; Secure",
            )
            .unwrap();
        let clean = r.headers(&headers, &net::Cookies::new());
        assert!(clean.contains("Bearer 1234****3456"));
        assert!(clean.contains("sid=****; user=****"));
        assert!(clean.contains("auth=****"));
        assert!(!clean.contains("Path="));
        assert_eq!(r.plain("example.com/serversecret"), "example.com/****");
        let url = r.url("https://example.com/p?token=abc%40secret&code=001#sensitive");
        assert_eq!(url, "https://example.com/p?token=****&code=001");
        let form = "pAsSwOrD=passcode&price=15";
        let result = r
            .body(form, "application/x-www-form-urlencoded", form.len())
            .unwrap();
        assert_eq!(result.0, "pAsSwOrD=****&price=15");
        let html = r#"<input value="hidden" type="password"><p>passcode firstsecret secondsecret abc@secret</p>"#;
        let result = r.body(html, "text/html", html.len()).unwrap();
        assert_eq!(result.0, "****<p>**** **** **** ****</p>");
    }

    #[test]
    fn uncertain_markup_never_reports_a_credential_as_plain_text() {
        for html in [
            r#"<input type="password" value="probe-credential""#,
            r#"<textarea name="password">probe-credential</textarea>"#,
            r#"<div data-api-key="probe-credential">dashboard</div>"#,
        ] {
            assert!(policy().body(html, "text/html", html.len()).is_none());
            assert!(
                !policy()
                    .json("html", json!(html))
                    .contains("probe-credential")
            );
        }
        let public = r#"<input name="price" value="15">"#;
        assert_eq!(
            policy().body(public, "text/html", public.len()).unwrap().0,
            public
        );
    }

    #[test]
    fn safe_preview_is_taken_after_redaction_at_a_utf8_boundary() {
        let mut r = policy();
        let page = "a".repeat(MAX_BODY);
        assert_eq!(r.body(&page, "text/plain", page.len()), Some((page, false)));
        let doc =
            json!({"access_token":"longprivatecredentials","caption":"净".repeat(MAX_BODY/3+1)})
                .to_string();
        let (body, trimmed) = r.body(&doc, "application/json", doc.len()).unwrap();
        assert!(trimmed && (PREVIEW - 2..=PREVIEW).contains(&body.len()));
        assert!(!body.contains("privatecredentials"));
        assert!(body.contains("long****ials"));
        assert!(r.body("{bad", "application/json", 4).is_none());
        assert!(r.body("password=secret", "text/plain", 15).is_none());
        assert!(r.body("binary", "application/octet-stream", 6).is_none());
    }
}
