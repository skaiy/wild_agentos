use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use once_cell::sync::Lazy;
use regex::Regex;
use tracing_appender::{non_blocking, rolling};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

use crate::config::settings::LoggingSettings;
use crate::observability::redact::redact_text;

pub struct LoggingGuard {
    _file_guard: Option<tracing_appender::non_blocking::WorkerGuard>,
}

impl Default for LoggingGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl LoggingGuard {
    pub fn new() -> Self {
        Self { _file_guard: None }
    }
}

pub fn init_logging(settings: &LoggingSettings) -> LoggingGuard {
    let mut guard = LoggingGuard::new();

    let level = parse_level(&settings.level);
    let mut env_filter = EnvFilter::from_default_env()
        .add_directive(level.into())
        .add_directive("redb=warn".parse().unwrap_or_default());

    for filter in &settings.filters {
        let directive_str = format!("{}={}", filter.module, filter.level.to_lowercase());
        if let Ok(directive) = directive_str.parse() {
            env_filter = env_filter.add_directive(directive);
        }
    }

    let mut layers = Vec::new();
    let fields = settings.sensitive_fields.clone();

    if settings.console_output {
        let writer = RedactingMakeWriter::new(std::io::stdout, fields.clone());
        let console_layer = if settings.format == "json" {
            fmt::layer()
                .with_target(true)
                .with_ansi(false)
                .json()
                .with_current_span(true)
                .with_span_list(true)
                .with_writer(writer)
                .with_filter(env_filter.clone())
                .boxed()
        } else {
            fmt::layer()
                .with_target(true)
                .with_ansi(true)
                .with_writer(writer)
                .with_filter(env_filter.clone())
                .boxed()
        };
        layers.push(console_layer);
    }

    if settings.file_output.enabled {
        if let Ok(()) = std::fs::create_dir_all(&settings.file_output.path) {
            let file_appender = match settings.file_output.rotation.as_str() {
                "daily" => rolling::RollingFileAppender::new(
                    rolling::Rotation::DAILY,
                    &settings.file_output.path,
                    &settings.file_output.prefix,
                ),
                "hourly" => rolling::RollingFileAppender::new(
                    rolling::Rotation::HOURLY,
                    &settings.file_output.path,
                    &settings.file_output.prefix,
                ),
                "minutely" => rolling::RollingFileAppender::new(
                    rolling::Rotation::MINUTELY,
                    &settings.file_output.path,
                    &settings.file_output.prefix,
                ),
                _ => rolling::RollingFileAppender::new(
                    rolling::Rotation::NEVER,
                    &settings.file_output.path,
                    &settings.file_output.prefix,
                ),
            };

            let (non_blocking_file, file_guard) = non_blocking(file_appender);
            guard._file_guard = Some(file_guard);

            let writer = RedactingMakeWriter::new(non_blocking_file, fields);
            let file_layer = if settings.format == "json" {
                fmt::layer()
                    .with_target(true)
                    .with_ansi(false)
                    .json()
                    .with_current_span(true)
                    .with_span_list(true)
                    .with_writer(writer)
                    .with_filter(env_filter)
                    .boxed()
            } else {
                fmt::layer()
                    .with_target(true)
                    .with_ansi(false)
                    .with_writer(writer)
                    .with_filter(env_filter)
                    .boxed()
            };
            layers.push(file_layer);
        }
    }

    if !layers.is_empty() {
        let _ = tracing_subscriber::registry().with(layers).try_init();
    }

    guard
}

fn parse_level(level: &str) -> tracing::Level {
    match level.to_lowercase().as_str() {
        "trace" => tracing::Level::TRACE,
        "debug" => tracing::Level::DEBUG,
        "info" => tracing::Level::INFO,
        "warn" | "warning" => tracing::Level::WARN,
        "error" => tracing::Level::ERROR,
        _ => tracing::Level::INFO,
    }
}

struct FieldRedactors {
    field: String,
    json: Regex,
    assign: Regex,
    colon: Regex,
}

type FieldRedactorCache = HashMap<Vec<String>, Arc<Vec<FieldRedactors>>>;

static FIELD_REDACTORS: Lazy<Mutex<FieldRedactorCache>> = Lazy::new(|| Mutex::new(HashMap::new()));

fn field_redactors(sensitive_fields: &[String]) -> Arc<Vec<FieldRedactors>> {
    let mut cache = FIELD_REDACTORS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if let Some(existing) = cache.get(sensitive_fields) {
        return existing.clone();
    }
    let compiled: Arc<Vec<FieldRedactors>> = Arc::new(
        sensitive_fields
            .iter()
            .filter_map(|field| {
                let json = Regex::new(&format!(r#""{}":\s*"[^"]*""#, regex::escape(field))).ok()?;
                // Stop at quotes so a `field=value` inside a JSON string does
                // not consume the closing quote and break the log line.
                let assign =
                    Regex::new(&format!(r#"{}=[^,\s\]"']+"#, regex::escape(field))).ok()?;
                let colon =
                    Regex::new(&format!(r#"{}:\s*[^,\s\}}"']+"#, regex::escape(field))).ok()?;
                Some(FieldRedactors {
                    field: field.clone(),
                    json,
                    assign,
                    colon,
                })
            })
            .collect(),
    );
    cache.insert(sensitive_fields.to_vec(), compiled.clone());
    compiled
}

pub fn sanitize_sensitive_fields(value: &str, sensitive_fields: &[String]) -> String {
    if sensitive_fields.is_empty() || !sensitive_fields.iter().any(|field| value.contains(field)) {
        return value.to_string();
    }
    let mut result = value.to_string();
    for redactor in field_redactors(sensitive_fields).iter() {
        // JSON object keys keep JSON syntax. Bare `field=value` and
        // `field: value` assignments must not inject quotes, or a JSON log
        // line whose string field contains that text becomes invalid JSON.
        let json_replacement = format!(r#""{}": "[REDACTED]""#, redactor.field);
        let assign_replacement = format!("{}=[REDACTED]", redactor.field);
        let colon_replacement = format!("{}: [REDACTED]", redactor.field);
        result = redactor
            .json
            .replace_all(&result, &json_replacement)
            .into_owned();
        result = redactor
            .assign
            .replace_all(&result, &assign_replacement)
            .into_owned();
        result = redactor
            .colon
            .replace_all(&result, &colon_replacement)
            .into_owned();
    }
    result
}

/// Render one JSON log object with correlation ids and secrets removed.
/// Used by tests and by operators who need a stable shape.
pub fn format_json_log_line(
    message: &str,
    sensitive_fields: &[String],
    extra: &[(&str, &str)],
) -> String {
    let ctx = crate::observability::current_context();
    let mut object = serde_json::Map::new();
    object.insert("message".into(), serde_json::json!(message));
    if let Some(ctx) = ctx {
        object.insert("trace_id".into(), serde_json::json!(ctx.trace_id));
        object.insert("span_id".into(), serde_json::json!(ctx.span_id));
        if let Some(id) = ctx.invocation_id {
            object.insert("invocation_id".into(), serde_json::json!(id));
        }
        if let Some(tenant) = ctx.tenant {
            object.insert("tenant".into(), serde_json::json!(tenant));
        }
    }
    for (k, v) in extra {
        object.insert((*k).to_string(), serde_json::json!(v));
    }
    let raw = serde_json::Value::Object(object).to_string();
    redact_text(&raw, sensitive_fields)
}

#[derive(Clone)]
struct RedactingMakeWriter<M> {
    inner: M,
    fields: Arc<Vec<String>>,
}

impl<M> RedactingMakeWriter<M> {
    fn new(inner: M, fields: Vec<String>) -> Self {
        Self {
            inner,
            fields: Arc::new(fields),
        }
    }
}

impl<'a, M> fmt::MakeWriter<'a> for RedactingMakeWriter<M>
where
    M: fmt::MakeWriter<'a> + Clone,
{
    type Writer = RedactingWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter {
            inner: self.inner.make_writer(),
            fields: self.fields.clone(),
            buf: Vec::new(),
        }
    }
}

struct RedactingWriter<W: Write> {
    inner: W,
    fields: Arc<Vec<String>>,
    buf: Vec<u8>,
}

impl<W: Write> Write for RedactingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_redacted()?;
        self.inner.flush()
    }
}

impl<W: Write> RedactingWriter<W> {
    fn flush_redacted(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&self.buf);
        let mut redacted = redact_text(&text, &self.fields);
        if let Some(ctx) = crate::observability::current_context() {
            redacted = inject_correlation_ids(&redacted, &ctx.trace_id, &ctx.span_id);
        }
        self.inner.write_all(redacted.as_bytes())?;
        self.buf.clear();
        Ok(())
    }
}

impl<W: Write> Drop for RedactingWriter<W> {
    fn drop(&mut self) {
        let _ = self.flush_redacted();
    }
}

fn inject_correlation_ids(line: &str, trace_id: &str, span_id: &str) -> String {
    let trimmed = line.trim_end();
    if trimmed.starts_with('{') {
        if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(trimmed) {
            if let Some(obj) = value.as_object_mut() {
                obj.entry("trace_id")
                    .or_insert_with(|| serde_json::json!(trace_id));
                // Child step logs carry the step span in `fields.span_id`.
                // Promote that id to the top level so a timeline `span_id`
                // search hits the log line, and keep the invocation span as
                // `parent_span_id`.
                let child_span = obj
                    .get("fields")
                    .and_then(|fields| fields.get("span_id"))
                    .and_then(|value| value.as_str())
                    .map(str::to_string);
                let current_span = child_span.as_deref().unwrap_or(span_id);
                obj.insert("span_id".into(), serde_json::json!(current_span));
                if child_span.as_deref().is_some_and(|child| child != span_id) {
                    obj.entry("parent_span_id")
                        .or_insert_with(|| serde_json::json!(span_id));
                }
                let mut out = value.to_string();
                if line.ends_with('\n') {
                    out.push('\n');
                }
                return out;
            }
        }
    }
    if line.contains("trace_id=") {
        return line.to_string();
    }
    let suffix = format!(" trace_id={trace_id} span_id={span_id}");
    if let Some(stripped) = line.strip_suffix('\n') {
        format!("{stripped}{suffix}\n")
    } else {
        format!("{line}{suffix}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_level() {
        assert_eq!(parse_level("trace"), tracing::Level::TRACE);
        assert_eq!(parse_level("DEBUG"), tracing::Level::DEBUG);
        assert_eq!(parse_level("Info"), tracing::Level::INFO);
        assert_eq!(parse_level("warn"), tracing::Level::WARN);
        assert_eq!(parse_level("ERROR"), tracing::Level::ERROR);
        assert_eq!(parse_level("unknown"), tracing::Level::INFO);
    }

    #[test]
    fn test_sanitize_sensitive_fields() {
        let sensitive = vec!["api_key".to_string(), "password".to_string()];

        let input = r#"{"api_key": "sk-secret123", "name": "test"}"#;
        let sanitized = sanitize_sensitive_fields(input, &sensitive);
        assert!(sanitized.contains("[REDACTED]"));
        assert!(!sanitized.contains("sk-secret123"));

        let input2 = r#"api_key=secret123, name=test"#;
        let sanitized2 = sanitize_sensitive_fields(input2, &sensitive);
        assert!(sanitized2.contains("[REDACTED]"));
        assert!(!sanitized2.contains("secret123"));
    }

    #[test]
    fn redacting_assignment_inside_json_string_keeps_the_line_parseable() {
        let sensitive = vec!["api_key".to_string(), "password".to_string()];
        let line = r#"{"message":"Cycle started","input":"Summarize this note. api_key=sk-liveverifydummy0123456789abcdef password=hunter2-live-verify"}"#;
        let sanitized = sanitize_sensitive_fields(line, &sensitive);
        let parsed: serde_json::Value =
            serde_json::from_str(&sanitized).expect("redacted JSON log line must stay parseable");
        let input = parsed["input"].as_str().expect("input field");
        assert!(
            !input.contains("sk-liveverifydummy0123456789abcdef"),
            "{sanitized}"
        );
        assert!(!input.contains("hunter2-live-verify"), "{sanitized}");
        assert!(input.contains("api_key=[REDACTED]"), "{sanitized}");
        assert!(input.contains("password=[REDACTED]"), "{sanitized}");
    }

    #[test]
    fn json_log_line_carries_trace_ids_and_redacts_secrets() {
        let ctx = crate::observability::ObsContext::invocation(
            "inv_log",
            "tenant-a",
            "project-a",
            Some("planner".into()),
            Some("1".into()),
        );
        let trace_id = ctx.trace_id.clone();
        let span_id = ctx.span_id.clone();
        let line = crate::observability::context::scope_sync(ctx, || {
            format_json_log_line(
                "calling model",
                &["api_key".to_string()],
                &[("api_key", "sk-abcdefghijklmnopqrstuvwxyz")],
            )
        });
        assert!(line.contains(&trace_id), "{line}");
        assert!(line.contains(&span_id), "{line}");
        assert!(line.contains("inv_log"), "{line}");
        assert!(!line.contains("sk-abcdefghijklmnopqrstuvwxyz"), "{line}");
        assert!(line.contains("[REDACTED]"), "{line}");
    }

    #[test]
    fn json_log_promotes_child_span_id_and_keeps_parent() {
        let parent = crate::observability::ObsContext::invocation(
            "inv_span",
            "tenant-a",
            "project-a",
            None,
            None,
        );
        let parent_span = parent.span_id.clone();
        let child_span = "childspan0000001";
        let raw = format!(
            r#"{{"fields":{{"message":"llm call","span_id":"{child_span}"}},"level":"INFO"}}"#
        );
        let correlated = crate::observability::context::scope_sync(parent, || {
            inject_correlation_ids(&raw, "trace-span-test", &parent_span)
        });
        let parsed: serde_json::Value =
            serde_json::from_str(correlated.trim()).expect("correlated JSON");
        assert_eq!(parsed["span_id"], child_span);
        assert_eq!(parsed["parent_span_id"], parent_span);
        assert_eq!(parsed["trace_id"], "trace-span-test");
        assert_eq!(parsed["fields"]["span_id"], child_span);
    }
}
