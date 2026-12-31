//! Minimal YAML subset used by Skill package manifests.
//!
//! Supports nested maps, scalar lists, lists of maps, quoted strings, and
//! inline JSON values. This is intentionally not a full YAML implementation:
//! package manifests stay small, and a dedicated parser keeps the dependency
//! graph unchanged.

use serde_json::{Map, Value};

/// Parse a Skill `skill.yaml` document into JSON.
pub fn parse_yaml(text: &str) -> Result<Value, String> {
    let lines = tokenize(text)?;
    if lines.is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    let mut idx = 0;
    let value = parse_block(&lines, &mut idx, lines[0].indent)?;
    if idx != lines.len() {
        return Err(format!(
            "skill.yaml: unexpected content at line {}",
            lines[idx].number
        ));
    }
    Ok(value)
}

#[derive(Debug, Clone)]
struct Line {
    number: usize,
    indent: usize,
    content: String,
}

fn tokenize(text: &str) -> Result<Vec<Line>, String> {
    let mut lines = Vec::new();
    for (i, raw) in text.lines().enumerate() {
        if raw.trim().is_empty() {
            continue;
        }
        let indent = raw.len() - raw.trim_start().len();
        if raw[..indent].contains('\t') {
            return Err(format!(
                "skill.yaml line {}: tabs are not allowed; use spaces",
                i + 1
            ));
        }
        let trimmed = strip_comment(raw.trim());
        if trimmed.is_empty() {
            continue;
        }
        lines.push(Line {
            number: i + 1,
            indent,
            content: trimmed.to_string(),
        });
    }
    Ok(lines)
}

fn strip_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single && !in_double => {
                return line[..i].trim_end();
            }
            _ => {}
        }
        i += 1;
    }
    line
}

fn parse_block(lines: &[Line], idx: &mut usize, indent: usize) -> Result<Value, String> {
    if *idx >= lines.len() {
        return Ok(Value::Null);
    }
    if lines[*idx].content.starts_with("- ") || lines[*idx].content == "-" {
        parse_list(lines, idx, indent)
    } else {
        parse_map(lines, idx, indent)
    }
}

fn parse_map(lines: &[Line], idx: &mut usize, indent: usize) -> Result<Value, String> {
    let mut map = Map::new();
    while *idx < lines.len() {
        let line = &lines[*idx];
        if line.indent < indent {
            break;
        }
        if line.indent > indent {
            return Err(format!(
                "skill.yaml line {}: unexpected indent",
                line.number
            ));
        }
        if line.content.starts_with("- ") || line.content == "-" {
            return Err(format!(
                "skill.yaml line {}: list item found where a mapping key was expected",
                line.number
            ));
        }
        let (key, rest) = split_key(&line.content)
            .map_err(|e| format!("skill.yaml line {}: {e}", line.number))?;
        *idx += 1;
        let value = if rest.is_empty() {
            if *idx < lines.len() && lines[*idx].indent > indent {
                parse_block(lines, idx, lines[*idx].indent)?
            } else {
                Value::Null
            }
        } else {
            parse_scalar(rest).map_err(|e| format!("skill.yaml line {}: {e}", line.number))?
        };
        if map.contains_key(&key) {
            return Err(format!(
                "skill.yaml line {}: duplicate key `{key}`",
                line.number
            ));
        }
        map.insert(key, value);
    }
    Ok(Value::Object(map))
}

fn parse_list(lines: &[Line], idx: &mut usize, indent: usize) -> Result<Value, String> {
    let mut items = Vec::new();
    while *idx < lines.len() {
        let line = &lines[*idx];
        if line.indent < indent {
            break;
        }
        if line.indent > indent {
            return Err(format!(
                "skill.yaml line {}: unexpected indent in list",
                line.number
            ));
        }
        let rest = if line.content == "-" {
            ""
        } else if let Some(rest) = line.content.strip_prefix("- ") {
            rest.trim()
        } else {
            break;
        };
        *idx += 1;
        let value = if rest.is_empty() {
            if *idx < lines.len() && lines[*idx].indent > indent {
                parse_block(lines, idx, lines[*idx].indent)?
            } else {
                Value::Null
            }
        } else if rest.contains(':') && !rest.starts_with('{') && !rest.starts_with('[') {
            // Inline `- key: value` starts a map that may continue on following lines.
            let (key, after) =
                split_key(rest).map_err(|e| format!("skill.yaml line {}: {e}", line.number))?;
            let mut map = Map::new();
            let first = if after.is_empty() {
                if *idx < lines.len() && lines[*idx].indent > indent {
                    parse_block(lines, idx, lines[*idx].indent)?
                } else {
                    Value::Null
                }
            } else {
                parse_scalar(after).map_err(|e| format!("skill.yaml line {}: {e}", line.number))?
            };
            map.insert(key, first);
            if *idx < lines.len() && lines[*idx].indent > indent {
                match parse_map(lines, idx, lines[*idx].indent)? {
                    Value::Object(extra) => {
                        for (k, v) in extra {
                            if map.contains_key(&k) {
                                return Err(format!(
                                    "skill.yaml: duplicate key `{k}` in list item"
                                ));
                            }
                            map.insert(k, v);
                        }
                    }
                    _ => {
                        return Err("skill.yaml: list item continuation must be a mapping".into());
                    }
                }
            }
            Value::Object(map)
        } else {
            parse_scalar(rest).map_err(|e| format!("skill.yaml line {}: {e}", line.number))?
        };
        items.push(value);
    }
    Ok(Value::Array(items))
}

fn split_key(content: &str) -> Result<(String, &str), String> {
    let Some((key, rest)) = content.split_once(':') else {
        return Err(format!("expected `key: value`, got `{content}`"));
    };
    let key = key.trim();
    if key.is_empty() {
        return Err("empty mapping key".into());
    }
    Ok((unquote(key), rest.trim()))
}

fn parse_scalar(raw: &str) -> Result<Value, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(Value::Null);
    }
    if raw.starts_with('{') || raw.starts_with('[') {
        return serde_json::from_str(raw).map_err(|e| format!("invalid inline JSON: {e}"));
    }
    if (raw.starts_with('"') && raw.ends_with('"'))
        || (raw.starts_with('\'') && raw.ends_with('\''))
    {
        return Ok(Value::String(unquote(raw)));
    }
    match raw {
        "true" | "True" => return Ok(Value::Bool(true)),
        "false" | "False" => return Ok(Value::Bool(false)),
        "null" | "Null" | "~" => return Ok(Value::Null),
        _ => {}
    }
    if let Ok(n) = raw.parse::<i64>() {
        return Ok(Value::Number(n.into()));
    }
    Ok(Value::String(raw.to_string()))
}

fn unquote(raw: &str) -> String {
    let raw = raw.trim();
    if raw.len() >= 2
        && ((raw.starts_with('"') && raw.ends_with('"'))
            || (raw.starts_with('\'') && raw.ends_with('\'')))
    {
        raw[1..raw.len() - 1]
            .replace("\\\"", "\"")
            .replace("\\'", "'")
    } else {
        raw.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_package_manifest() {
        let yaml = r#"
apiVersion: agentos.dev/v1
kind: Skill
metadata:
  iri: skill://fixtures/demo
  name: demo
  version: 1.0.0
spec:
  description: Demo
  allowed_roles: ["DA"]
  capabilities:
    - knowledge.read
  dependencies:
    - iri: skill://other
      version: 1.2.3
  input_schema: {"type":"object"}
package:
  schema: agentos.dev/skill-package/v1
  side_effect_level: read
"#;
        let value = parse_yaml(yaml).unwrap();
        assert_eq!(value["metadata"]["version"], "1.0.0");
        assert_eq!(value["spec"]["allowed_roles"][0], "DA");
        assert_eq!(value["spec"]["capabilities"][0], "knowledge.read");
        assert_eq!(value["spec"]["dependencies"][0]["version"], "1.2.3");
        assert_eq!(value["spec"]["input_schema"]["type"], "object");
        assert_eq!(value["package"]["side_effect_level"], "read");
    }
}
