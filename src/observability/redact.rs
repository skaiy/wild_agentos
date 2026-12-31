//! Secret redaction for log lines and structured fields.
//!
//! Configured field names and credential-shaped values are replaced with
//! `[REDACTED]`. Callers must never log the original secret after this.

use crate::utils::secret_scan;

const REDACTED: &str = "[REDACTED]";

/// Redact configured field assignments and credential-shaped tokens in `text`.
pub fn redact_text(text: &str, sensitive_fields: &[String]) -> String {
    if !needs_redaction(text, sensitive_fields) {
        return text.to_string();
    }
    let mut result = crate::utils::sanitize_sensitive_fields(text, sensitive_fields);
    result = redact_bearer(&result);
    result = redact_secret_scan_matches(&result);
    result
}

fn needs_redaction(text: &str, sensitive_fields: &[String]) -> bool {
    if sensitive_fields.iter().any(|field| text.contains(field)) {
        return true;
    }
    if contains_ignore_ascii_case(text, "bearer ") {
        return true;
    }
    const MARKERS: &[&str] = &[
        "sk-",
        "ghp_",
        "github_pat_",
        "AKIA",
        "xoxb-",
        "xoxa-",
        "xoxp-",
        "xoxr-",
        "xoxs-",
        "-----BEGIN ",
    ];
    MARKERS.iter().any(|marker| text.contains(marker))
}

fn contains_ignore_ascii_case(text: &str, needle: &str) -> bool {
    text.as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

/// True when `name` is a configured sensitive field or looks like a credential key.
pub fn is_sensitive_field(name: &str, sensitive_fields: &[String]) -> bool {
    let lowered = name.to_ascii_lowercase();
    if sensitive_fields.iter().any(|field| {
        field.eq_ignore_ascii_case(&lowered) || lowered.contains(&field.to_ascii_lowercase())
    }) {
        return true;
    }
    const NEEDLES: &[&str] = &[
        "api_key",
        "apikey",
        "password",
        "secret",
        "token",
        "authorization",
        "credential",
        "private_key",
        "access_key",
    ];
    NEEDLES.iter().any(|needle| lowered.contains(needle))
}

fn redact_bearer(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let lower = text.to_ascii_lowercase();
    let mut rest = text;
    let mut rest_lower = lower.as_str();
    while let Some(idx) = rest_lower.find("bearer ") {
        out.push_str(&rest[..idx]);
        out.push_str("Bearer ");
        out.push_str(REDACTED);
        let after = idx + "bearer ".len();
        let token_len = rest[after..]
            .find(|c: char| c.is_whitespace() || c == '"' || c == '\'' || c == ',')
            .unwrap_or(rest[after..].len());
        rest = &rest[after + token_len..];
        rest_lower = &rest_lower[after + token_len..];
    }
    out.push_str(rest);
    out
}

fn redact_secret_scan_matches(text: &str) -> String {
    if !secret_scan::contains_plaintext_secret(text) {
        return text.to_string();
    }
    // Replace credential-shaped runs without echoing the matched bytes.
    let mut result = redact_prefixed(text, "sk-");
    result = redact_prefixed(&result, "ghp_");
    result = redact_prefixed(&result, "github_pat_");
    result = redact_slack(&result);
    result = redact_prefixed(&result, "AKIA");
    if secret_scan::contains_private_key(&result) {
        result = redact_private_key_block(&result);
    }
    result
}

fn redact_prefixed(text: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(idx) = rest.find(prefix) {
        out.push_str(&rest[..idx]);
        out.push_str(REDACTED);
        let after = &rest[idx + prefix.len()..];
        let token_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
            .unwrap_or(after.len());
        rest = &after[token_len..];
    }
    out.push_str(rest);
    out
}

fn redact_slack(text: &str) -> String {
    let mut result = text.to_string();
    for prefix in ["xoxb-", "xoxa-", "xoxp-", "xoxr-", "xoxs-"] {
        result = redact_prefixed(&result, prefix);
    }
    result
}

fn redact_private_key_block(text: &str) -> String {
    let begin = "-----BEGIN ";
    let end = "-----END ";
    let Some(start) = text.find(begin) else {
        return text.to_string();
    };
    let Some(end_rel) = text[start..].find(end) else {
        return format!("{}{REDACTED}", &text[..start]);
    };
    let end_at = start + end_rel;
    let Some(line_end) = text[end_at..].find('\n') else {
        return format!("{}{REDACTED}", &text[..start]);
    };
    format!("{}{REDACTED}{}", &text[..start], &text[end_at + line_end..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_configured_fields_and_sk_keys() {
        let fields = vec!["api_key".to_string(), "password".to_string()];
        let input = r#"{"api_key":"sk-abcdefghijklmnopqrstuvwxyz","password":"hunter2"}"#;
        let redacted = redact_text(input, &fields);
        assert!(!redacted.contains("sk-abcdefghijklmnopqrstuvwxyz"));
        assert!(!redacted.contains("hunter2"));
        assert!(redacted.contains(REDACTED));
    }

    #[test]
    fn redacts_bearer_tokens() {
        let redacted = redact_text("Authorization: Bearer super-secret-token-value", &[]);
        assert!(!redacted.contains("super-secret-token-value"));
        assert!(redacted.contains(REDACTED));
    }
}
