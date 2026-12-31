//! Redact secrets from values before they are persisted to audit or history.
//!
//! Two detectors run together:
//! - credential-looking object keys (same family as the client-audit ingest
//!   check);
//! - plaintext credential *values* from [`crate::utils::secret_scan`].
//!
//! Callers must persist the returned value, never the original. Matched
//! secret text is replaced with `[REDACTED]` and is not logged.

use serde_json::{Map, Value};
use unicode_normalization::UnicodeNormalization;

use crate::utils::secret_scan::contains_plaintext_secret;

const REDACTED: &str = "[REDACTED]";

/// Long credential words. Each one is at least five characters.
const LONG_SENSITIVE_NEEDLES: &[&str] = &[
    "apikey",
    "token",
    "password",
    "authorization",
    "secret",
    "credential",
    "privatekey",
    "accesskey",
    "bearer",
    "cookie",
    "passwd",
];

/// Short credential words. Each one matches a whole segment and nothing else.
const SHORT_SENSITIVE_NEEDLES: &[&str] = &["jwt", "pwd", "otp", "pin"];

/// True when `key` names a credential.
pub fn is_sensitive_field(key: &str) -> bool {
    let folded: String = key.nfkc().collect();
    let segments = credential_segments(&folded);
    if segments
        .iter()
        .any(|segment| SHORT_SENSITIVE_NEEDLES.contains(&segment.as_str()))
    {
        return true;
    }
    let compact = segments.join("");
    LONG_SENSITIVE_NEEDLES
        .iter()
        .any(|needle| compact.contains(needle))
}

fn credential_segments(folded: &str) -> Vec<String> {
    let chars: Vec<char> = folded.chars().collect();
    let mut segments = Vec::new();
    let mut current = String::new();
    for index in 0..chars.len() {
        let character = chars[index];
        if !character.is_alphanumeric() {
            push_segment(&mut segments, &mut current);
            continue;
        }
        if !current.is_empty()
            && segment_boundary(chars[index - 1], character, chars.get(index + 1).copied())
        {
            push_segment(&mut segments, &mut current);
        }
        current.push(character);
    }
    push_segment(&mut segments, &mut current);
    segments
}

fn push_segment(segments: &mut Vec<String>, current: &mut String) {
    if !current.is_empty() {
        segments.push(current.to_ascii_lowercase());
        current.clear();
    }
}

fn segment_boundary(previous: char, current: char, next: Option<char>) -> bool {
    let letter_digit = (previous.is_alphabetic() && current.is_numeric())
        || (previous.is_numeric() && current.is_alphabetic());
    let camel = previous.is_lowercase() && current.is_uppercase();
    let acronym = previous.is_uppercase()
        && current.is_uppercase()
        && next.is_some_and(|character| character.is_lowercase());
    letter_digit || camel || acronym
}

/// Return a copy of `value` with credential keys and secret values replaced.
pub fn redact_value(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut out = Map::new();
            for (key, child) in object {
                if is_sensitive_field(key) {
                    out.insert(key.clone(), Value::String(REDACTED.to_string()));
                } else {
                    out.insert(key.clone(), redact_value(child));
                }
            }
            Value::Object(out)
        }
        Value::Array(values) => Value::Array(values.iter().map(redact_value).collect()),
        Value::String(text) => Value::String(redact_text(text)),
        other => other.clone(),
    }
}

/// Redact a free-form string that may embed a credential or a JSON object
/// with credential keys.
pub fn redact_text(text: &str) -> String {
    if contains_plaintext_secret(text) {
        return REDACTED.to_string();
    }
    if is_sensitive_field(text) {
        return REDACTED.to_string();
    }
    if let Ok(parsed) = serde_json::from_str::<Value>(text) {
        let redacted = redact_value(&parsed);
        if redacted != parsed {
            return redacted.to_string();
        }
    }
    text.to_string()
}

/// Redact secrets in persisted history without treating ordinary prose that
/// merely mentions a credential word as a secret.
pub fn redact_history_text(text: &str) -> String {
    if let Ok(parsed) = serde_json::from_str::<Value>(text) {
        let redacted = redact_history_value(&parsed);
        if redacted != parsed {
            return redacted.to_string();
        }
        return text.to_string();
    }
    if contains_plaintext_secret(text) {
        REDACTED.to_string()
    } else {
        text.to_string()
    }
}

fn redact_history_value(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut out = Map::new();
            for (key, child) in object {
                if is_sensitive_field(key) {
                    out.insert(key.clone(), Value::String(REDACTED.to_string()));
                } else {
                    out.insert(key.clone(), redact_history_value(child));
                }
            }
            Value::Object(out)
        }
        Value::Array(values) => Value::Array(values.iter().map(redact_history_value).collect()),
        Value::String(text) => Value::String(redact_history_text(text)),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redacts_sensitive_keys_and_secret_values_before_persist() {
        let input = json!({
            "tool": "http_request",
            "api_key": "should-not-persist",
            "nested": { "accessToken": "abc", "keep": "visible" },
            "note": "ghp_abcdefghijklmnopqrstuvwxyz1234567890ABCD"
        });
        let redacted = redact_value(&input);
        let encoded = redacted.to_string();
        assert!(!encoded.contains("should-not-persist"));
        assert!(!encoded.contains("abc"));
        assert!(!encoded.contains("ghp_"));
        assert_eq!(redacted["nested"]["keep"], "visible");
        assert_eq!(redacted["api_key"], REDACTED);
        assert_eq!(redacted["nested"]["accessToken"], REDACTED);
        assert_eq!(redacted["note"], REDACTED);
    }

    #[test]
    fn redacts_error_strings_that_embed_credential_json() {
        let text = r#"tool failed: {"api_key":"do-not-return"}"#;
        assert_eq!(redact_text(text), REDACTED);
    }

    #[test]
    fn keeps_ordinary_text() {
        assert_eq!(redact_text("validation passed"), "validation passed");
        assert!(!is_sensitive_field("keyboard"));
        assert!(!is_sensitive_field("pinned"));
    }

    #[test]
    fn history_redaction_keeps_prose_and_strips_secrets() {
        let history = r#"[{"role":"user","content":"please rotate the token"},{"role":"tool","api_key":"should-not-persist","content":"ghp_abcdefghijklmnopqrstuvwxyz1234567890ABCD"}]"#;
        let redacted = redact_history_text(history);
        assert!(redacted.contains("please rotate the token"));
        assert!(!redacted.contains("should-not-persist"));
        assert!(!redacted.contains("ghp_"));
        assert_eq!(
            redact_history_text("plain conversation"),
            "plain conversation"
        );
    }
}
