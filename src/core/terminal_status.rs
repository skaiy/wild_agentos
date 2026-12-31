//! Single source of truth for task terminal status.
//!
//! SSE, the graph store, the task API, and invocation projection all read
//! these helpers. A finished run is never reported as success unless the
//! pipeline status is an explicit success value.

/// Status written on a task that finished successfully.
pub const COMPLETED: &str = "completed";
/// Status written on a task that finished without success.
pub const FAILED: &str = "failed";
/// Status written on a cancelled task.
pub const CANCELLED: &str = "cancelled";

/// Pipeline statuses that mean the work actually succeeded.
pub fn is_success_status(status: &str) -> bool {
    matches!(status, "success" | "completed" | "succeeded")
}

/// Statuses that close a task record.
pub fn is_terminal_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "failed" | "cancelled" | "canceled" | "success" | "succeeded"
    )
}

/// Graph / list / Runs status for a pipeline result.
///
/// Success becomes `completed`. Cancel stays `cancelled`. Every other
/// finished status, including timeout and exhausted PDCA, becomes `failed`.
pub fn graph_status_for_result(status: &str) -> &'static str {
    if is_success_status(status) {
        COMPLETED
    } else if matches!(status, "cancelled" | "canceled") {
        CANCELLED
    } else {
        FAILED
    }
}

/// SSE / console completion status. Existing clients that read
/// `status: success` for a real success keep working.
pub fn sse_status_for_result(status: &str) -> &'static str {
    if is_success_status(status) {
        "success"
    } else if matches!(status, "cancelled" | "canceled") {
        "cancelled"
    } else {
        "failed"
    }
}

/// Bus event that closes an SSE stream for this pipeline status.
pub fn terminal_event_type(status: &str) -> &'static str {
    if is_success_status(status) {
        "TASK_COMPLETED"
    } else {
        "TASK_FAILED"
    }
}

/// Stable error class for a failed run. Empty when the run succeeded.
pub fn error_class_for_result(status: &str, summary: &str) -> Option<&'static str> {
    if is_success_status(status) {
        return None;
    }
    Some(classify_error_text(&format!("{status} {summary}")))
}

/// Classify an error string as a stable class.
pub fn classify_error_text(text: &str) -> &'static str {
    let lower = text.to_ascii_lowercase();
    if lower.contains("llm_not_configured") {
        "llm_not_configured"
    } else if lower.contains("timeout") || lower.contains("timed out") {
        "timeout"
    } else if lower.contains("cancelled") || lower.contains("canceled") {
        "cancelled"
    } else if lower.contains("429") || lower.contains("rate limit") {
        "rate_limited"
    } else if lower.contains("401") || lower.contains("403") || lower.contains("unauthorized") {
        "llm_auth"
    } else if lower.contains("pdca") && lower.contains("exhaust") {
        "pdca_exhausted"
    } else {
        "task_failed"
    }
}

/// Non-retryable failures must stop PDCA immediately.
pub fn is_non_retryable_error(text: &str) -> bool {
    matches!(
        classify_error_text(text),
        "llm_not_configured" | "llm_auth" | "cancelled"
    )
}

/// Read a status field from a terminal event payload.
///
/// Accepts a JSON object (`{"status":"failed",...}`) or a bare status
/// string. An empty object is not treated as success.
pub fn status_from_terminal_payload(event_type: &str, payload: &str) -> String {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) {
        if let Some(status) = value.get("status").and_then(|v| v.as_str()) {
            if !status.is_empty() {
                return status.to_string();
            }
        }
        if value.as_object().is_some_and(|map| map.is_empty()) {
            return if event_type == "TASK_FAILED" {
                FAILED.to_string()
            } else {
                // Scheduler used to publish `{}`. That is not evidence of success.
                String::new()
            };
        }
    }
    if event_type == "TASK_FAILED" {
        FAILED.to_string()
    } else if event_type == "TASK_COMPLETED" {
        // A completion event with no status is not success.
        String::new()
    } else {
        String::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn success_aliases_stay_success_for_sse_clients() {
        for status in ["success", "completed", "succeeded"] {
            assert!(is_success_status(status));
            assert_eq!(sse_status_for_result(status), "success");
            assert_eq!(graph_status_for_result(status), "completed");
            assert_eq!(terminal_event_type(status), "TASK_COMPLETED");
        }
    }

    #[test]
    fn failed_timeout_and_exhausted_are_failed_everywhere() {
        for status in ["failed", "timeout", "partial_success", "partial_failure"] {
            assert!(!is_success_status(status));
            assert_eq!(sse_status_for_result(status), "failed");
            assert_eq!(graph_status_for_result(status), "failed");
            assert_eq!(terminal_event_type(status), "TASK_FAILED");
        }
    }

    #[test]
    fn empty_completion_payload_is_not_success() {
        assert_eq!(status_from_terminal_payload("TASK_COMPLETED", "{}"), "");
        assert_eq!(
            status_from_terminal_payload("TASK_FAILED", r#"{"status":"failed"}"#),
            "failed"
        );
        assert_eq!(
            sse_status_for_result(&status_from_terminal_payload(
                "TASK_COMPLETED",
                r#"{"status":"failed","summary":"llm_not_configured"}"#
            )),
            "failed"
        );
    }

    #[test]
    fn llm_not_configured_is_non_retryable() {
        assert!(is_non_retryable_error(
            "llm_not_configured: gateway/provider API key is empty"
        ));
        assert!(!is_non_retryable_error(
            "LLM API error (429 Too Many Requests)"
        ));
        assert_eq!(
            classify_error_text("Agent Plan failed: llm_not_configured"),
            "llm_not_configured"
        );
    }
}
