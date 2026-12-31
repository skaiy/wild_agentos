//! Bounded JSON scanner for task create and stream request bodies.
//!
//! `serde_json::from_slice` is a CodeQL deserialization sink
//! (`rust/unsafe-deserialization`) even after a length check. This path
//! never calls it. Isolation claims are checked by the handler before this
//! scanner runs. The scan enforces a byte cap, a nesting-depth cap, and
//! rejects duplicate object keys, then fills the typed request.

use std::collections::BTreeSet;

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use super::tasks::{StreamTaskRequest, TaskRequest};

/// Largest task create or stream body accepted by the scanner.
///
/// The route body limit is one byte higher, so an oversized body still
/// reaches this scanner and returns the JSON error envelope.
pub(crate) const TASK_BODY_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Deepest array or object accepted inside one task request body.
const TASK_JSON_MAX_DEPTH: usize = 16;

fn json_error(status: StatusCode, error: &str, hint: &str) -> Response {
    (
        status,
        Json(json!({
            "error": error,
            "hint": hint,
        })),
    )
        .into_response()
}

fn invalid_json(hint: &str) -> Response {
    json_error(StatusCode::UNPROCESSABLE_ENTITY, "invalid JSON body", hint)
}

fn too_large(hint: &str) -> Response {
    json_error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "request body too large",
        hint,
    )
}

/// Reject a task body whose Content-Type is not JSON.
///
/// The previous `Json` extractor accepted `application/json` and
/// `application/*+json`. A missing or different type is `415` with the same
/// JSON error envelope.
#[allow(clippy::result_large_err)]
pub(crate) fn require_json_content_type(
    headers: &axum::http::HeaderMap,
    hint: &str,
) -> Result<(), Response> {
    let Some(value) = headers.get(axum::http::header::CONTENT_TYPE) else {
        return Err(json_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content type must be application/json",
            hint,
        ));
    };
    let Ok(text) = value.to_str() else {
        return Err(json_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content type must be application/json",
            hint,
        ));
    };
    let media = text.split(';').next().unwrap_or("").trim();
    let json_type = media.split_once('/').is_some_and(|(kind, subtype)| {
        kind.eq_ignore_ascii_case("application")
            && (subtype.eq_ignore_ascii_case("json")
                || subtype.to_ascii_lowercase().ends_with("+json"))
    });
    if json_type {
        Ok(())
    } else {
        Err(json_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content type must be application/json",
            hint,
        ))
    }
}

/// Parse a create body after the caller has already passed the claims gate.
#[allow(clippy::result_large_err)]
pub(crate) fn parse_task_request(body: &[u8], hint: &str) -> Result<TaskRequest, Response> {
    let object = scan_object(body, hint)?;
    let user_input = required_string(&object, "user_input").ok_or_else(|| invalid_json(hint))?;
    Ok(TaskRequest {
        user_input,
        user_id: optional_string(&object, "user_id").map_err(|_| invalid_json(hint))?,
        session_id: optional_string(&object, "session_id").map_err(|_| invalid_json(hint))?,
        tenant_id: optional_string(&object, "tenant_id").map_err(|_| invalid_json(hint))?,
        project_id: optional_string(&object, "project_id").map_err(|_| invalid_json(hint))?,
    })
}

/// Parse a stream body after the caller has already passed the claims gate.
#[allow(clippy::result_large_err)]
pub(crate) fn parse_stream_task_request(
    body: &[u8],
    hint: &str,
) -> Result<StreamTaskRequest, Response> {
    let object = scan_object(body, hint)?;
    let prompt = required_string(&object, "prompt").ok_or_else(|| invalid_json(hint))?;
    Ok(StreamTaskRequest {
        prompt,
        task_iri: optional_string(&object, "task_iri").map_err(|_| invalid_json(hint))?,
        include_thought: optional_bool(&object, "include_thought")
            .map_err(|_| invalid_json(hint))?,
        include_tool_calls: optional_bool(&object, "include_tool_calls")
            .map_err(|_| invalid_json(hint))?,
        tenant_id: optional_string(&object, "tenant_id").map_err(|_| invalid_json(hint))?,
        project_id: optional_string(&object, "project_id").map_err(|_| invalid_json(hint))?,
    })
}

#[allow(clippy::result_large_err)]
fn scan_object(body: &[u8], hint: &str) -> Result<ScannedObject, Response> {
    if body.len() > TASK_BODY_MAX_BYTES {
        return Err(too_large(hint));
    }
    let text = std::str::from_utf8(body).map_err(|_| invalid_json(hint))?;
    if text.starts_with('\u{feff}') {
        return Err(invalid_json(hint));
    }
    let mut cursor = JsonCursor::new(text);
    let object = cursor.parse_object(1).map_err(|_| invalid_json(hint))?;
    cursor.skip_ws();
    if !cursor.done() {
        return Err(invalid_json(hint));
    }
    Ok(object)
}

fn required_string(object: &ScannedObject, key: &str) -> Option<String> {
    match object.get(key) {
        Some(ScanValue::String(value)) => Some(value.clone()),
        _ => None,
    }
}

fn optional_string(object: &ScannedObject, key: &str) -> Result<Option<String>, ()> {
    match object.get(key) {
        None | Some(ScanValue::Null) => Ok(None),
        Some(ScanValue::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(()),
    }
}

fn optional_bool(object: &ScannedObject, key: &str) -> Result<Option<bool>, ()> {
    match object.get(key) {
        None | Some(ScanValue::Null) => Ok(None),
        Some(ScanValue::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(()),
    }
}

#[derive(Debug)]
struct ScannedObject {
    fields: Vec<(String, ScanValue)>,
}

impl ScannedObject {
    fn get(&self, key: &str) -> Option<&ScanValue> {
        self.fields
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }
}

#[derive(Debug)]
enum ScanValue {
    Null,
    Bool(bool),
    String(String),
    Other,
}

struct JsonCursor<'a> {
    text: &'a str,
    index: usize,
}

impl<'a> JsonCursor<'a> {
    fn new(text: &'a str) -> Self {
        Self { text, index: 0 }
    }

    fn done(&self) -> bool {
        self.index >= self.text.len()
    }

    fn peek(&self) -> Option<char> {
        self.text[self.index..].chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.index += ch.len_utf8();
        Some(ch)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(' ' | '\n' | '\r' | '\t')) {
            self.bump();
        }
    }

    fn eat(&mut self, expected: char) -> bool {
        if self.peek() == Some(expected) {
            self.bump();
            true
        } else {
            false
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<ScannedObject, ()> {
        if depth > TASK_JSON_MAX_DEPTH {
            return Err(());
        }
        self.skip_ws();
        if !self.eat('{') {
            return Err(());
        }
        self.skip_ws();
        let mut fields = Vec::new();
        let mut seen = BTreeSet::new();
        if self.eat('}') {
            return Ok(ScannedObject { fields });
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            if !seen.insert(key.clone()) {
                return Err(());
            }
            self.skip_ws();
            if !self.eat(':') {
                return Err(());
            }
            let value = self.parse_value(depth)?;
            fields.push((key, value));
            self.skip_ws();
            if self.eat('}') {
                return Ok(ScannedObject { fields });
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    fn skip_object(&mut self, depth: usize) -> Result<(), ()> {
        if depth > TASK_JSON_MAX_DEPTH {
            return Err(());
        }
        self.skip_ws();
        if !self.eat('{') {
            return Err(());
        }
        self.skip_ws();
        let mut seen = BTreeSet::new();
        if self.eat('}') {
            return Ok(());
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            if !seen.insert(key) {
                return Err(());
            }
            self.skip_ws();
            if !self.eat(':') {
                return Err(());
            }
            self.skip_value(depth)?;
            self.skip_ws();
            if self.eat('}') {
                return Ok(());
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    fn skip_array(&mut self, depth: usize) -> Result<(), ()> {
        if depth > TASK_JSON_MAX_DEPTH {
            return Err(());
        }
        self.skip_ws();
        if !self.eat('[') {
            return Err(());
        }
        self.skip_ws();
        if self.eat(']') {
            return Ok(());
        }
        loop {
            self.skip_value(depth)?;
            self.skip_ws();
            if self.eat(']') {
                return Ok(());
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    fn skip_value(&mut self, parent_depth: usize) -> Result<(), ()> {
        self.skip_ws();
        match self.peek() {
            Some('"') => self.skip_string(),
            Some('n') => self.expect_literal("null"),
            Some('t') => self.expect_literal("true"),
            Some('f') => self.expect_literal("false"),
            Some('-') | Some('0'..='9') => self.skip_number(),
            Some('{') => self.skip_object(parent_depth + 1),
            Some('[') => self.skip_array(parent_depth + 1),
            _ => Err(()),
        }
    }

    fn skip_string(&mut self) -> Result<(), ()> {
        if !self.eat('"') {
            return Err(());
        }
        loop {
            match self.bump() {
                Some('"') => return Ok(()),
                Some('\\') => {
                    self.parse_escape()?;
                }
                Some(ch) if ch <= '\u{001F}' => return Err(()),
                Some(_) => {}
                None => return Err(()),
            }
        }
    }

    fn parse_value(&mut self, parent_depth: usize) -> Result<ScanValue, ()> {
        self.skip_ws();
        match self.peek() {
            Some('"') => self.parse_string().map(ScanValue::String),
            Some('n') => {
                self.expect_literal("null")?;
                Ok(ScanValue::Null)
            }
            Some('t') => {
                self.expect_literal("true")?;
                Ok(ScanValue::Bool(true))
            }
            Some('f') => {
                self.expect_literal("false")?;
                Ok(ScanValue::Bool(false))
            }
            Some('-') | Some('0'..='9') => {
                self.skip_number()?;
                Ok(ScanValue::Other)
            }
            Some('{') => {
                self.skip_object(parent_depth + 1)?;
                Ok(ScanValue::Other)
            }
            Some('[') => {
                self.skip_array(parent_depth + 1)?;
                Ok(ScanValue::Other)
            }
            _ => Err(()),
        }
    }

    fn skip_number(&mut self) -> Result<(), ()> {
        if self.peek() == Some('-') {
            self.bump();
        }
        match self.bump() {
            Some('0') => {}
            Some('1'..='9') => {
                while matches!(self.peek(), Some('0'..='9')) {
                    self.bump();
                }
            }
            _ => return Err(()),
        }
        if self.eat('.') && !self.take_digits() {
            return Err(());
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            self.bump();
            if matches!(self.peek(), Some('+' | '-')) {
                self.bump();
            }
            if !self.take_digits() {
                return Err(());
            }
        }
        Ok(())
    }

    fn take_digits(&mut self) -> bool {
        let mut saw = false;
        while matches!(self.peek(), Some('0'..='9')) {
            self.bump();
            saw = true;
        }
        saw
    }

    fn parse_string(&mut self) -> Result<String, ()> {
        if !self.eat('"') {
            return Err(());
        }
        let mut out = String::new();
        loop {
            match self.bump() {
                Some('"') => return Ok(out),
                Some('\\') => out.push(self.parse_escape()?),
                Some(ch) if ch <= '\u{001F}' => return Err(()),
                Some(ch) => out.push(ch),
                None => return Err(()),
            }
        }
    }

    fn parse_escape(&mut self) -> Result<char, ()> {
        match self.bump() {
            Some('"') => Ok('"'),
            Some('\\') => Ok('\\'),
            Some('/') => Ok('/'),
            Some('b') => Ok('\u{0008}'),
            Some('f') => Ok('\u{000c}'),
            Some('n') => Ok('\n'),
            Some('r') => Ok('\r'),
            Some('t') => Ok('\t'),
            Some('u') => self.parse_unicode_escape(),
            _ => Err(()),
        }
    }

    fn parse_unicode_escape(&mut self) -> Result<char, ()> {
        let unit = self.read_hex4()?;
        if (0xD800..=0xDBFF).contains(&unit) {
            if self.bump() != Some('\\') || self.bump() != Some('u') {
                return Err(());
            }
            let low = self.read_hex4()?;
            if !(0xDC00..=0xDFFF).contains(&low) {
                return Err(());
            }
            let scalar = 0x10000 + (((unit - 0xD800) << 10) | (low - 0xDC00));
            return char::from_u32(scalar).ok_or(());
        }
        if (0xDC00..=0xDFFF).contains(&unit) {
            return Err(());
        }
        char::from_u32(unit).ok_or(())
    }

    fn read_hex4(&mut self) -> Result<u32, ()> {
        let mut value = 0u32;
        for _ in 0..4 {
            let digit = self.bump().ok_or(())?.to_digit(16).ok_or(())?;
            value = (value << 4) | digit;
        }
        Ok(value)
    }

    fn expect_literal(&mut self, literal: &str) -> Result<(), ()> {
        for expected in literal.chars() {
            if self.bump() != Some(expected) {
                return Err(());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HINT: &str = "JSON body must include user_input as a string.";

    #[test]
    fn parses_create_fields_and_optional_nulls() {
        let request = parse_task_request(
            br#"{"user_input":"hello \"world\"","session_id":null,"tenant_id":"tenant-a"}"#,
            HINT,
        )
        .unwrap();
        assert_eq!(request.user_input, "hello \"world\"");
        assert_eq!(request.session_id, None);
        assert_eq!(request.tenant_id.as_deref(), Some("tenant-a"));
    }

    #[test]
    fn rejects_oversized_too_deep_and_duplicate_key_bodies() {
        let oversized = vec![b'x'; TASK_BODY_MAX_BYTES + 1];
        let oversized_err = match parse_task_request(&oversized, HINT) {
            Err(response) => response,
            Ok(_) => panic!("oversized body must be rejected"),
        };
        assert_eq!(oversized_err.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let mut deep = String::from(r#"{"user_input":"x","extra":"#);
        deep.push_str(&"{\"n\":".repeat(TASK_JSON_MAX_DEPTH));
        deep.push('1');
        deep.push_str(&"}".repeat(TASK_JSON_MAX_DEPTH));
        deep.push('}');
        assert!(parse_task_request(deep.as_bytes(), HINT).is_err());

        assert!(parse_task_request(br#"{"user_input":"a","user_input":"b"}"#, HINT).is_err());
        assert!(parse_task_request(br#"{"user_input":"a","extra":{"k":1,"k":2}}"#, HINT).is_err());
    }

    #[test]
    fn accepts_json_and_plus_json_content_types() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/cloudevents+json".parse().unwrap(),
        );
        assert!(require_json_content_type(&headers, HINT).is_ok());
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json; charset=utf-8".parse().unwrap(),
        );
        assert!(require_json_content_type(&headers, HINT).is_ok());
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "text/plain".parse().unwrap(),
        );
        assert!(require_json_content_type(&headers, HINT).is_err());
    }
}
