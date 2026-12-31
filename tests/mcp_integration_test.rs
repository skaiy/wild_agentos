use axum::{routing::post, Json, Router};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use wild_agent_os_core::tools::mcp_client::McpClient;
use wild_agent_os_core::tools::skill_registry::SkillRegistry;

// ── Mock MCP Server ──────────────────────────────────────────────

/// Standard mock MCP handler: responds to tools/list with 3 browser tools,
/// tools/call with a mock result, and other methods with error.
async fn mock_mcp_handler(Json(body): Json<Value>) -> Json<Value> {
    let method = body.get("method").and_then(|m| m.as_str()).unwrap_or("");
    let id = body.get("id").and_then(|v| v.as_u64()).unwrap_or(0);

    match method {
        "tools/list" => Json(json!({
            "jsonrpc": "2.0",
            "result": {
                "tools": [
                    {
                        "name": "browser_navigate",
                        "description": "Navigate to a URL in the browser",
                        "input_schema": {
                            "type": "object",
                            "properties": {
                                "url": {"type": "string", "description": "The URL to navigate to"}
                            },
                            "required": ["url"]
                        }
                    },
                    {
                        "name": "browser_click",
                        "description": "Click an element on the page",
                        "input_schema": {
                            "type": "object",
                            "properties": {
                                "selector": {"type": "string", "description": "CSS selector"}
                            },
                            "required": ["selector"]
                        }
                    },
                    {
                        "name": "browser_snapshot",
                        "description": "Take a screenshot of the current page",
                        "input_schema": {"type": "object", "properties": {}}
                    }
                ]
            },
            "id": id
        })),
        "tools/call" => {
            let tool_name = body["params"]["name"].as_str().unwrap_or("unknown");
            Json(json!({
                "jsonrpc": "2.0",
                "result": {
                    "content": [{
                        "type": "text",
                        "text": serde_json::to_string(&json!({
                            "status": "ok",
                            "tool": tool_name,
                            "result": "mock execution successful"
                        })).unwrap_or_default()
                    }]
                },
                "id": id
            }))
        }
        _ => Json(json!({
            "jsonrpc": "2.0",
            "error": {"code": -32601, "message": "Method not found"},
            "id": id
        })),
    }
}

/// Handler that returns a single tool named "tool_a"
async fn mock_mcp_handler_a(Json(body): Json<Value>) -> Json<Value> {
    let id = body.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
    Json(json!({
        "jsonrpc": "2.0",
        "result": {
            "tools": [{"name": "tool_a", "description": "Tool A", "input_schema": {}}]
        },
        "id": id
    }))
}

/// Handler that returns a single tool named "tool_b"
async fn mock_mcp_handler_b(Json(body): Json<Value>) -> Json<Value> {
    let id = body.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
    Json(json!({
        "jsonrpc": "2.0",
        "result": {
            "tools": [{"name": "tool_b", "description": "Tool B", "input_schema": {}}]
        },
        "id": id
    }))
}

static EGRESS_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
static EGRESS_BUSY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

struct AllowlistGuard {
    previous: Option<std::ffi::OsString>,
}

impl AllowlistGuard {
    fn set(origins: &str) -> Self {
        while EGRESS_BUSY
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_err()
        {
            std::thread::yield_now();
        }
        let previous = {
            let _lock = EGRESS_LOCK
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let previous = std::env::var_os("AGENTOS_EGRESS_ALLOWED_ORIGINS");
            std::env::set_var("AGENTOS_EGRESS_ALLOWED_ORIGINS", origins);
            previous
        };
        Self { previous }
    }
}

impl Drop for AllowlistGuard {
    fn drop(&mut self) {
        {
            let _lock = EGRESS_LOCK
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            match self.previous.take() {
                Some(value) => std::env::set_var("AGENTOS_EGRESS_ALLOWED_ORIGINS", value),
                None => std::env::remove_var("AGENTOS_EGRESS_ALLOWED_ORIGINS"),
            }
        }
        EGRESS_BUSY.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

fn allow_fixture_origins(origins: &str) -> AllowlistGuard {
    AllowlistGuard::set(origins)
}

/// Start a mock MCP server on a random port and return its address.
async fn start_mock_server(router: Router) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    addr
}

fn chrome_router() -> Router {
    Router::new().route("/mcp", post(mock_mcp_handler))
}

// ── Tests ────────────────────────────────────────────────────────

#[tokio::test]
async fn test_mcp_client_register_and_connect() {
    let addr = start_mock_server(chrome_router()).await;
    let _egress = allow_fixture_origins(&format!("http://{addr}"));
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    assert!(client.list_servers().is_empty());

    // Register
    client.register_server("chrome", &url);
    let state = client.get_server("chrome").unwrap();
    assert_eq!(state.status, "registered");
    assert_eq!(state.tools.len(), 0);

    // Connect
    let tools = client.connect("chrome").await.unwrap();
    assert_eq!(tools.len(), 3);

    let state = client.get_server("chrome").unwrap();
    assert_eq!(state.status, "connected");
    assert_eq!(state.tools.len(), 3);

    // Tool names
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"browser_navigate"));
    assert!(names.contains(&"browser_click"));
    assert!(names.contains(&"browser_snapshot"));

    // List servers
    assert_eq!(client.list_servers().len(), 1);
}

#[tokio::test]
async fn test_mcp_client_call_tool() {
    let addr = start_mock_server(chrome_router()).await;
    let _egress = allow_fixture_origins(&format!("http://{addr}"));
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    client.register_server("chrome", &url);
    client.connect("chrome").await.unwrap();

    // Call navigate tool
    let result = client
        .call_tool(
            "chrome",
            "browser_navigate",
            &json!({"url": "https://example.com"}),
        )
        .await;
    assert!(result.is_ok());
    let content = result.unwrap();
    let content_str = content.to_string();
    assert!(
        content_str.contains("browser_navigate"),
        "result should mention tool name: {}",
        content_str
    );

    // Call unknown tool → should error
    let err = client.call_tool("chrome", "nonexistent", &json!({})).await;
    assert!(err.is_err(), "unknown tool should return error");
}

#[tokio::test]
async fn test_mcp_client_all_tools() {
    let addr = start_mock_server(chrome_router()).await;
    let _egress = allow_fixture_origins(&format!("http://{addr}"));
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    client.register_server("chrome", &url);
    client.connect("chrome").await.unwrap();

    let all = client.all_tools();
    assert_eq!(all.len(), 3);
    // Each entry is (server_name, McpTool)
    assert!(all.iter().all(|(s, _)| s == "chrome"));
}

#[tokio::test]
async fn test_mcp_client_register_to_skill_registry() {
    let addr = start_mock_server(chrome_router()).await;
    let _egress = allow_fixture_origins(&format!("http://{addr}"));
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    client.register_server("chrome", &url);
    client.connect("chrome").await.unwrap();

    let registry = SkillRegistry::new();
    client.register_tools_to_skill_registry(&registry);

    // The registry should now have 3 MCP skills.
    // There's no public API to query count, so we verify no panic/error occurred.
}

#[tokio::test]
async fn test_mcp_client_connection_failure_is_visible() {
    // 不可达地址：连接必须失败（不再伪装 connected_fallback / 假工具）。
    let mut client = McpClient::new();
    client.register_server("offline", "http://127.0.0.1:1/mcp");

    let result = client.connect("offline").await;
    assert!(
        result.is_err(),
        "unreachable MCP HTTP must surface connect error"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        !err.to_lowercase().contains("simulated"),
        "error must not be masked as simulated: {err}"
    );

    let state = client.get_server("offline").unwrap();
    assert!(
        state.status.starts_with("error"),
        "status should be error:*, got {}",
        state.status
    );
    assert!(state.tools.is_empty());
    assert!(state.error.is_some());
}

#[tokio::test]
async fn test_mcp_http_call_tool_failure_is_visible() {
    // tools/list 正常，tools/call 返回 500：调用必须 Err，且不含 simulated。
    async fn list_ok_call_fail(Json(body): Json<Value>) -> axum::response::Response {
        use axum::response::IntoResponse;
        let method = body.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let id = body.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
        match method {
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "result": {
                    "tools": [{
                        "name": "browser_navigate",
                        "description": "Navigate",
                        "input_schema": {"type": "object", "properties": {}}
                    }]
                },
                "id": id
            }))
            .into_response(),
            _ => (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "upstream boom",
            )
                .into_response(),
        }
    }

    let addr = start_mock_server(Router::new().route("/mcp", post(list_ok_call_fail))).await;
    let _egress = allow_fixture_origins(&format!("http://{addr}"));
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    client.register_server("chrome", &url);
    client.connect("chrome").await.unwrap();

    let result = client
        .call_tool(
            "chrome",
            "browser_navigate",
            &json!({"url": "https://example.com"}),
        )
        .await;
    assert!(result.is_err(), "HTTP transport failure must be Err");
    let err = result.unwrap_err().to_string();
    assert!(
        !err.to_lowercase().contains("simulated"),
        "must not return simulated payload: {err}"
    );
}

#[tokio::test]
async fn test_multiple_mcp_servers() {
    let addr_a = start_mock_server(Router::new().route("/mcp", post(mock_mcp_handler_a))).await;
    let addr_b = start_mock_server(Router::new().route("/mcp", post(mock_mcp_handler_b))).await;
    let _egress = allow_fixture_origins(&format!("http://{addr_a},http://{addr_b}"));

    let mut client = McpClient::new();
    client.register_server("server_a", &format!("http://{}/mcp", addr_a));
    client.register_server("server_b", &format!("http://{}/mcp", addr_b));

    client.connect("server_a").await.unwrap();
    client.connect("server_b").await.unwrap();

    assert_eq!(client.list_servers().len(), 2);

    let all = client.all_tools();
    assert_eq!(all.len(), 2);

    let names: Vec<&str> = all.iter().map(|(_, t)| t.name.as_str()).collect();
    assert!(names.contains(&"tool_a"));
    assert!(names.contains(&"tool_b"));
}

#[tokio::test]
async fn test_mcp_client_idempotent_connect() {
    let addr = start_mock_server(chrome_router()).await;
    let _egress = allow_fixture_origins(&format!("http://{addr}"));
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    client.register_server("chrome", &url);

    // Connect twice — second call should still work
    client.connect("chrome").await.unwrap();
    let tools = client.connect("chrome").await.unwrap();
    assert_eq!(tools.len(), 3);
}

#[tokio::test]
async fn test_mcp_client_unknown_server_error() {
    let mut client = McpClient::new();
    let result = client.connect("nonexistent").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_mcp_client_tool_not_found_error() {
    let addr = start_mock_server(chrome_router()).await;
    let url = format!("http://{}/mcp", addr);

    let mut client = McpClient::new();
    client.register_server("chrome", &url);

    // Call before connect — should error because status != connected
    let result = client
        .call_tool("chrome", "browser_navigate", &json!({}))
        .await;
    assert!(result.is_err());
}
