//! Bounded JSON scanner for action-proposal request bodies.
//!
//! `serde_json::from_slice` is a CodeQL deserialization sink
//! (`rust/unsafe-deserialization`) even after a length check. This path
//! never calls it. Isolation claims are checked by the handler before this
//! scanner runs.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Map, Number, Value};

use crate::action_preview::{ApplyPolicy, ProposeRequest};

const BODY_MAX_BYTES: usize = 16_384;
const JSON_MAX_DEPTH: usize = 16;
const MAX_OBJECT_KEYS: usize = 32;
const MAX_ARRAY_ITEMS: usize = 32;
const MAX_STRING_CHARS: usize = 2_048;
const MAX_ACTION_ID_CHARS: usize = 128;
const MAX_TARGET_CHARS: usize = 256;

fn invalid_json() -> Box<Response> {
    Box::new(
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_json"})),
        )
            .into_response(),
    )
}

fn too_large() -> Box<Response> {
    Box::new(
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({"error": "request body too large"})),
        )
            .into_response(),
    )
}

const MAX_REASON_CHARS: usize = 512;

/// Parse an optional reject body after the caller has already passed the claims gate.
/// An empty object is accepted. Unknown fields and duplicate keys are rejected.
pub(super) fn parse_reject_reason(body: &[u8]) -> Result<Option<String>, Box<Response>> {
    if body.len() > BODY_MAX_BYTES {
        return Err(too_large());
    }
    let text = std::str::from_utf8(body).map_err(|_| invalid_json())?;
    if text.starts_with('\u{feff}') {
        return Err(invalid_json());
    }
    let mut cursor = JsonCursor::new(text);
    cursor.parse_reject_object().map_err(|_| invalid_json())
}

/// Parse a proposal body after the caller has already passed the claims gate.
pub(super) fn parse_propose_request(body: &[u8]) -> Result<ProposeRequest, Box<Response>> {
    if body.len() > BODY_MAX_BYTES {
        return Err(too_large());
    }
    let text = std::str::from_utf8(body).map_err(|_| invalid_json())?;
    if text.starts_with('\u{feff}') {
        return Err(invalid_json());
    }
    let mut cursor = JsonCursor::new(text);
    let request = cursor.parse_propose_object().map_err(|_| invalid_json())?;
    validate_propose_request(&request)?;
    Ok(request)
}

fn validate_propose_request(request: &ProposeRequest) -> Result<(), Box<Response>> {
    if request.action_id.trim().is_empty()
        || request.action_id.chars().count() > MAX_ACTION_ID_CHARS
    {
        return Err(invalid_json());
    }
    if request
        .target
        .as_ref()
        .is_some_and(|target| target.trim().is_empty() || target.chars().count() > MAX_TARGET_CHARS)
    {
        return Err(invalid_json());
    }
    if request.params.len() > MAX_OBJECT_KEYS {
        return Err(invalid_json());
    }
    Ok(())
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

    fn parse_reject_object(&mut self) -> Result<Option<String>, ()> {
        self.skip_ws();
        if !self.eat('{') {
            return Err(());
        }
        self.skip_ws();
        let mut reason = None;
        let mut seen = std::collections::BTreeSet::new();
        if !self.eat('}') {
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
                match key.as_str() {
                    "reason" => {
                        let value = self.parse_string_value()?;
                        if value.chars().count() > MAX_REASON_CHARS {
                            return Err(());
                        }
                        reason = Some(value);
                    }
                    _ => return Err(()),
                }
                self.skip_ws();
                if self.eat('}') {
                    break;
                }
                if !self.eat(',') {
                    return Err(());
                }
            }
        }
        self.skip_ws();
        if !self.done() {
            return Err(());
        }
        Ok(reason)
    }

    fn parse_propose_object(&mut self) -> Result<ProposeRequest, ()> {
        self.skip_ws();
        if !self.eat('{') {
            return Err(());
        }
        self.skip_ws();
        let mut action_id = None;
        let mut target = None;
        let mut params = Map::new();
        let mut policy = ApplyPolicy::Auto;
        let mut seen = std::collections::BTreeSet::new();
        if !self.eat('}') {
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
                match key.as_str() {
                    "action_id" => action_id = Some(self.parse_string_value()?),
                    "target" => target = self.parse_optional_string()?,
                    "params" => params = self.parse_object_map(1)?,
                    "policy" => policy = parse_policy(&self.parse_string_value()?)?,
                    _ => return Err(()),
                }
                self.skip_ws();
                if self.eat('}') {
                    break;
                }
                if !self.eat(',') {
                    return Err(());
                }
            }
        }
        self.skip_ws();
        if !self.done() {
            return Err(());
        }
        Ok(ProposeRequest {
            action_id: action_id.ok_or(())?,
            target,
            params,
            policy,
        })
    }

    fn parse_optional_string(&mut self) -> Result<Option<String>, ()> {
        self.skip_ws();
        match self.peek() {
            Some('"') => self.parse_string().map(Some),
            Some('n') => {
                self.expect_literal("null")?;
                Ok(None)
            }
            _ => Err(()),
        }
    }

    fn parse_string_value(&mut self) -> Result<String, ()> {
        self.skip_ws();
        self.parse_string()
    }

    fn parse_object_map(&mut self, depth: usize) -> Result<Map<String, Value>, ()> {
        if depth > JSON_MAX_DEPTH {
            return Err(());
        }
        self.skip_ws();
        if !self.eat('{') {
            return Err(());
        }
        self.skip_ws();
        let mut map = Map::new();
        if self.eat('}') {
            return Ok(map);
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            if map.contains_key(&key) || map.len() >= MAX_OBJECT_KEYS {
                return Err(());
            }
            self.skip_ws();
            if !self.eat(':') {
                return Err(());
            }
            let value = self.parse_value(depth)?;
            map.insert(key, value);
            self.skip_ws();
            if self.eat('}') {
                return Ok(map);
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<Vec<Value>, ()> {
        if depth > JSON_MAX_DEPTH {
            return Err(());
        }
        self.skip_ws();
        if !self.eat('[') {
            return Err(());
        }
        self.skip_ws();
        let mut items = Vec::new();
        if self.eat(']') {
            return Ok(items);
        }
        loop {
            if items.len() >= MAX_ARRAY_ITEMS {
                return Err(());
            }
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            if self.eat(']') {
                return Ok(items);
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    fn parse_value(&mut self, depth: usize) -> Result<Value, ()> {
        self.skip_ws();
        match self.peek() {
            Some('"') => self.parse_string().map(Value::String),
            Some('n') => {
                self.expect_literal("null")?;
                Ok(Value::Null)
            }
            Some('t') => {
                self.expect_literal("true")?;
                Ok(Value::Bool(true))
            }
            Some('f') => {
                self.expect_literal("false")?;
                Ok(Value::Bool(false))
            }
            Some('-') | Some('0'..='9') => self.parse_number(),
            Some('{') => self.parse_object_map(depth + 1).map(Value::Object),
            Some('[') => self.parse_array(depth + 1).map(Value::Array),
            _ => Err(()),
        }
    }

    fn parse_number(&mut self) -> Result<Value, ()> {
        let start = self.index;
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
        let raw = &self.text[start..self.index];
        if let Ok(integer) = raw.parse::<i64>() {
            return Ok(Value::Number(integer.into()));
        }
        if let Ok(unsigned) = raw.parse::<u64>() {
            return Ok(Value::Number(unsigned.into()));
        }
        let float: f64 = raw.parse().map_err(|_| ())?;
        Number::from_f64(float).map(Value::Number).ok_or(())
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
            if out.chars().count() > MAX_STRING_CHARS {
                return Err(());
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

fn parse_policy(raw: &str) -> Result<ApplyPolicy, ()> {
    match raw {
        "auto" => Ok(ApplyPolicy::Auto),
        "require_approval" => Ok(ApplyPolicy::RequireApproval),
        "preview_only" => Ok(ApplyPolicy::PreviewOnly),
        _ => Err(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_preview_only_proposal() {
        let request = parse_propose_request(
            br#"{"action_id":"GenerateRepairOrder","target":"P0A80","params":{"vehicle_vin":"LVIN123","soh":91},"policy":"preview_only"}"#,
        )
        .unwrap();
        assert_eq!(request.action_id, "GenerateRepairOrder");
        assert_eq!(request.target.as_deref(), Some("P0A80"));
        assert_eq!(request.params["vehicle_vin"], "LVIN123");
        assert_eq!(request.params["soh"], 91);
        assert_eq!(request.policy, ApplyPolicy::PreviewOnly);
    }

    #[test]
    fn rejects_unknown_fields_and_invalid_json() {
        assert!(parse_propose_request(br#"{"action_id":"AppendFaq","extra":true}"#).is_err());
        assert!(parse_propose_request(br#"{not-json"#).is_err());
        assert!(parse_propose_request(br#"{"target":"P0A80"}"#).is_err());
        assert!(parse_propose_request(br#"{"action_id":"   "}"#).is_err());
        assert!(
            parse_propose_request(br#"{"action_id":"AppendFaq","action_id":"MarkRecall"}"#)
                .is_err()
        );
        assert!(parse_propose_request(
            br#"{"action_id":"AppendFaq","params":{"code":"P0A80","code":"P0A81"}}"#
        )
        .is_err());
        let mut too_many = String::from(r#"{"action_id":"AppendFaq","params":{"#);
        for index in 0..33 {
            if index > 0 {
                too_many.push(',');
            }
            too_many.push_str(&format!(r#""k{index}":1"#));
        }
        too_many.push_str("}}");
        assert!(parse_propose_request(too_many.as_bytes()).is_err());
    }

    #[test]
    fn parses_an_optional_reject_reason_and_rejects_duplicate_keys() {
        assert_eq!(parse_reject_reason(br#"{}"#).unwrap(), None);
        assert_eq!(
            parse_reject_reason(br#"{"reason":"scope changed"}"#).unwrap(),
            Some("scope changed".into())
        );
        assert!(parse_reject_reason(br#"{"reason":"a","reason":"b"}"#).is_err());
        assert!(parse_reject_reason(br#"{"extra":true}"#).is_err());
    }
}
