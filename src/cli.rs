//! Command-line entry points for `wild-agent-os-core`.
//!
//! The default invocation still starts the HTTP/gRPC servers. Extra
//! subcommands exist so a new checkout can ask for help or diagnose the
//! local environment without guessing flags.

use crate::config::settings::{parse_grpc_listen_addr, parse_http_listen_port, Settings};
use crate::utils::healthcheck::HEALTHCHECK_ARG;
use serde::Serialize;
use std::env;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::Command as ProcessCommand;
use std::time::Duration;

/// Parsed top-level command. Unknown arguments are rejected instead of
/// silently starting the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Serve,
    Help,
    Doctor { json: bool },
    Healthcheck,
}

/// Parse argv (including the program name). `healthcheck` stays a bare
/// argument so existing container probes keep working.
pub fn parse_args<I, S>(args: I) -> Result<Command, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut args = args.into_iter();
    let _program = args.next();
    let Some(first) = args.next() else {
        return Ok(Command::Serve);
    };
    match first.as_ref() {
        "-h" | "--help" | "help" => {
            if args.next().is_some() {
                return Err("help takes no extra arguments (try --help)".to_string());
            }
            Ok(Command::Help)
        }
        "doctor" => {
            let mut json = false;
            for arg in args {
                match arg.as_ref() {
                    "--json" => json = true,
                    "-h" | "--help" => return Ok(Command::Help),
                    other => {
                        return Err(format!(
                            "unknown doctor argument: {other} (try `wild-agent-os-core doctor --help`)"
                        ));
                    }
                }
            }
            Ok(Command::Doctor { json })
        }
        HEALTHCHECK_ARG => {
            if args.next().is_some() {
                return Err("healthcheck takes no extra arguments (try --help)".to_string());
            }
            Ok(Command::Healthcheck)
        }
        "serve" => {
            if args.next().is_some() {
                return Err("serve takes no extra arguments (try --help)".to_string());
            }
            Ok(Command::Serve)
        }
        other => Err(format!(
            "unknown argument: {other}\nTry `wild-agent-os-core --help` for usage, or `wild-agent-os-core doctor` to check this machine."
        )),
    }
}

pub fn help_text() -> &'static str {
    r#"Wild AgentOS core

Usage:
  wild-agent-os-core              Start the HTTP and gRPC servers
  wild-agent-os-core serve        Same as the default invocation
  wild-agent-os-core doctor       Check toolchain, config, ports, and local auth
  wild-agent-os-core doctor --json
  wild-agent-os-core healthcheck  Probe GET /health on the local HTTP port
  wild-agent-os-core --help       Show this help

First run (no paid API key):
  ./scripts/quickstart.sh
  make quickstart

After the first build, prefer the binary so the command does not recompile:
  ./target/debug/wild-agent-os-core doctor
  ./target/debug/wild-agent-os-core --help

Local development needs AGENTOS_JWT_SECRET (at least 32 random bytes).
Mint a local token with ./scripts/mint_local_token.sh after Core is running.
See docs/00-quickstart.md.
"#
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Pass,
    Warn,
    Fail,
}

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_step: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub checks: Vec<Check>,
}

impl DoctorReport {
    pub fn exit_code(&self) -> i32 {
        if self.ok {
            0
        } else {
            1
        }
    }

    pub fn render_text(&self) -> String {
        let mut out = String::from("Wild AgentOS doctor\n");
        for check in &self.checks {
            let mark = match check.status {
                CheckStatus::Pass => "PASS",
                CheckStatus::Warn => "WARN",
                CheckStatus::Fail => "FAIL",
            };
            out.push_str(&format!("[{mark}] {}: {}\n", check.name, check.detail));
            if let Some(step) = &check.next_step {
                out.push_str(&format!("       next: {step}\n"));
            }
        }
        if self.ok {
            out.push_str("Doctor found no blocking problems.\n");
        } else {
            out.push_str("Doctor found blocking problems. Fix the FAIL items and re-run.\n");
        }
        out
    }
}

/// Run environment checks. Never prints secret values.
pub fn run_doctor() -> DoctorReport {
    let checks = vec![
        check_command_version(
            "rustc",
            &["--version"],
            Some("1.92.0"),
            "Install the pinned toolchain from rust-toolchain.toml (rustup will pick it up automatically).",
        ),
        check_command_version(
            "cargo",
            &["--version"],
            None,
            "Install Rust from https://rustup.rs so cargo is on PATH.",
        ),
        check_command_version(
            "protoc",
            &["--version"],
            None,
            "Install Protocol Buffers (Debian/Ubuntu: sudo apt-get install protobuf-compiler).",
        ),
        check_command_version(
            "python3",
            &["--version"],
            None,
            "Install Python 3; quickstart and helper scripts use it.",
        ),
        check_command_version(
            "curl",
            &["--version"],
            None,
            "Install curl; quickstart uses it to call the local HTTP API.",
        ),
        check_native_cxx(),
        check_config(),
        check_auth(),
        check_http_port(),
        check_grpc_port(),
        check_gateway(),
        check_embedding(),
    ];

    let ok = checks.iter().all(|check| check.status != CheckStatus::Fail);
    DoctorReport { ok, checks }
}

fn check_command_version(
    program: &str,
    args: &[&str],
    expected_substr: Option<&str>,
    next_step: &str,
) -> Check {
    match ProcessCommand::new(program).args(args).output() {
        Ok(output) if output.status.success() => {
            let text = String::from_utf8_lossy(&output.stdout);
            let line = text.lines().next().unwrap_or("").trim();
            if let Some(expected) = expected_substr {
                if !line.contains(expected) {
                    return Check {
                        name: program.to_string(),
                        status: CheckStatus::Warn,
                        detail: format!("{line} (this repo pins {expected})"),
                        next_step: Some(next_step.to_string()),
                    };
                }
            }
            Check {
                name: program.to_string(),
                status: CheckStatus::Pass,
                detail: if line.is_empty() {
                    "available".to_string()
                } else {
                    line.to_string()
                },
                next_step: None,
            }
        }
        Ok(output) => Check {
            name: program.to_string(),
            status: CheckStatus::Fail,
            detail: format!("exited with {}", output.status),
            next_step: Some(next_step.to_string()),
        },
        Err(_) => Check {
            name: program.to_string(),
            status: CheckStatus::Fail,
            detail: "not found on PATH".to_string(),
            next_step: Some(next_step.to_string()),
        },
    }
}

fn command_succeeds(program: &str, args: &[&str]) -> bool {
    ProcessCommand::new(program)
        .args(args)
        .output()
        .map(|output| output.status.success())
        .unwrap_or(false)
}

fn cxx_can_build(compiler: &str) -> bool {
    let src = std::env::temp_dir().join(format!(
        "wao-doctor-cxx-{}-{}.cc",
        std::process::id(),
        compiler.replace('/', "_")
    ));
    let out = src.with_extension("out");
    if std::fs::write(
        &src,
        "#include <memory>\n#include <string>\nint main(){return std::string(\"ok\").empty();}\n",
    )
    .is_err()
    {
        return false;
    }
    let ok = command_succeeds(
        compiler,
        &[
            "-std=c++17",
            src.to_str().unwrap_or(""),
            "-o",
            out.to_str().unwrap_or(""),
        ],
    );
    let _ = std::fs::remove_file(&src);
    let _ = std::fs::remove_file(&out);
    ok
}

fn native_link_lib() -> &'static str {
    if cfg!(target_os = "macos") {
        "c++"
    } else {
        "stdc++"
    }
}

fn rustc_can_link(linker: Option<&str>) -> bool {
    // rustc's default linker is `cc`. A machine can compile C++ with g++ and
    // still fail the final link if `cc` cannot find the C++ standard library.
    let src = std::env::temp_dir().join(format!("wao-doctor-link-{}.rs", std::process::id()));
    let out = src.with_extension("bin");
    let source = format!(
        "#[link(name = \"{}\")] extern \"C\" {{}}\nfn main() {{}}\n",
        native_link_lib()
    );
    if std::fs::write(&src, source).is_err() {
        return false;
    }
    let src_s = src.to_str().unwrap_or("");
    let out_s = out.to_str().unwrap_or("");
    let linker_flag = linker.map(|name| format!("linker={name}"));
    let ok = if let Some(flag) = linker_flag.as_deref() {
        command_succeeds(
            "rustc",
            &[
                "--crate-name",
                "wao_doctor_link",
                "-C",
                flag,
                src_s,
                "-o",
                out_s,
            ],
        )
    } else {
        command_succeeds(
            "rustc",
            &["--crate-name", "wao_doctor_link", src_s, "-o", out_s],
        )
    };
    let _ = std::fs::remove_file(&src);
    let _ = std::fs::remove_file(&out);
    ok
}

/// Classify the native C++ toolchain without compiling. Used by doctor and tests.
pub fn classify_native_toolchain(
    default_compile: bool,
    default_link: bool,
    fallback_compile: bool,
    fallback_link: bool,
) -> CheckStatus {
    if default_compile && default_link {
        CheckStatus::Pass
    } else if fallback_compile && fallback_link {
        CheckStatus::Warn
    } else {
        CheckStatus::Fail
    }
}

fn check_native_cxx() -> Check {
    let default_cxx = env::var("CXX").unwrap_or_else(|_| "c++".to_string());
    let default_compile = cxx_can_build(&default_cxx);
    let default_link = rustc_can_link(None);
    let fallback_compile = if cfg!(target_os = "macos") {
        default_compile
    } else {
        cxx_can_build("g++")
    };
    let fallback_link = if cfg!(target_os = "macos") {
        default_link
    } else {
        rustc_can_link(Some("gcc"))
    };
    match classify_native_toolchain(
        default_compile,
        default_link,
        fallback_compile,
        fallback_link,
    ) {
        CheckStatus::Pass => Check {
            name: "c++ toolchain".to_string(),
            status: CheckStatus::Pass,
            detail: format!(
                "C++ compiler `{default_cxx}` and the default Rust linker can build native code"
            ),
            next_step: None,
        },
        CheckStatus::Warn => Check {
            name: "c++ toolchain".to_string(),
            status: CheckStatus::Warn,
            detail: format!(
                "default compiler `{default_cxx}` or the default Rust linker cannot build native C++; gcc/g++ can. Setting CXX=g++ alone is not enough if `cc` cannot find libstdc++. quickstart and make build will set CC=gcc CXX=g++ and use gcc as the linker"
            ),
            next_step: Some(
                "Install the C++ packages for your OS in docs/00-quickstart.md. Then run ./scripts/quickstart.sh or make build."
                    .to_string(),
            ),
        },
        CheckStatus::Fail => Check {
            name: "c++ toolchain".to_string(),
            status: CheckStatus::Fail,
            detail: "cannot compile and link a trivial C++ program (RocksDB/tree-sitter need this)"
                .to_string(),
            next_step: Some(
                "Install the C++ compiler and standard library for your OS (see docs/00-quickstart.md), then re-run doctor."
                    .to_string(),
            ),
        },
    }
}

fn check_config() -> Check {
    if !Path::new("config.yaml").exists() {
        return Check {
            name: "config.yaml".to_string(),
            status: CheckStatus::Fail,
            detail: "config.yaml was not found in the current directory".to_string(),
            next_step: Some(
                "Run this command from the repository root, or set AGENT_OS_CONFIG_PROFILE=development."
                    .to_string(),
            ),
        };
    }
    match Settings::load() {
        Ok(settings) => match settings.validate() {
            Ok(()) => Check {
                name: "config.yaml".to_string(),
                status: CheckStatus::Pass,
                detail: "loaded and validated".to_string(),
                next_step: None,
            },
            Err(error) => Check {
                name: "config.yaml".to_string(),
                status: CheckStatus::Fail,
                detail: error,
                next_step: Some(
                    "Fix the named field in config.yaml or the matching AGENT_OS_* variable."
                        .to_string(),
                ),
            },
        },
        Err(error) => Check {
            name: "config.yaml".to_string(),
            status: CheckStatus::Fail,
            detail: error.to_string(),
            next_step: Some(
                "Fix config.yaml, data/config_override.json, or the named environment variable."
                    .to_string(),
            ),
        },
    }
}

/// Length and default-value checks only. The secret itself is never copied
/// into the report.
pub fn jwt_secret_status(secret: Option<&str>) -> Check {
    match secret.map(str::trim).filter(|value| !value.is_empty()) {
        None => Check {
            name: "AGENTOS_JWT_SECRET".to_string(),
            status: CheckStatus::Fail,
            detail: "not set".to_string(),
            next_step: Some(
                "For local HS256 development, export at least 32 random bytes. Example: export AGENTOS_JWT_SECRET=\"$(openssl rand -hex 32)\". Then mint a token with ./scripts/mint_local_token.sh, or run ./scripts/quickstart.sh."
                    .to_string(),
            ),
        },
        Some("agentos-dev-secret-change-in-prod") => Check {
            name: "AGENTOS_JWT_SECRET".to_string(),
            status: CheckStatus::Fail,
            detail: "set to the built-in default, which startup rejects".to_string(),
            next_step: Some(
                "Replace it with at least 32 random bytes. Do not reuse the documented default."
                    .to_string(),
            ),
        },
        Some(value) if value.len() < 32 => Check {
            name: "AGENTOS_JWT_SECRET".to_string(),
            status: CheckStatus::Fail,
            detail: format!("set, but only {} bytes (need at least 32)", value.len()),
            next_step: Some("Generate a longer secret, for example with openssl rand -hex 32.".to_string()),
        },
        Some(_) => Check {
            name: "AGENTOS_JWT_SECRET".to_string(),
            status: CheckStatus::Pass,
            detail: "set (value not shown)".to_string(),
            next_step: None,
        },
    }
}

fn check_jwt_secret() -> Check {
    jwt_secret_status(env::var("AGENTOS_JWT_SECRET").ok().as_deref())
}

fn production_environment() -> bool {
    env::var("AGENTOS_ENV").is_ok_and(|value| value.eq_ignore_ascii_case("production"))
}

/// Judge the configured auth mode. OIDC deployments are not asked for an HS256 secret.
pub fn check_auth() -> Check {
    let mode = env::var("AGENTOS_AUTH_MODE").unwrap_or_else(|_| "hs256".to_string());
    if mode != "hs256" && mode != "oidc" {
        return Check {
            name: "AGENTOS_AUTH_MODE".to_string(),
            status: CheckStatus::Fail,
            detail: format!("unsupported value {mode:?}"),
            next_step: Some(
                "Set AGENTOS_AUTH_MODE to hs256 for local development, or oidc with AGENTOS_OIDC_JWKS_URL, AGENTOS_OIDC_ISSUER, and AGENTOS_OIDC_AUDIENCE."
                    .to_string(),
            ),
        };
    }
    if production_environment() && mode != "oidc" {
        return Check {
            name: "AGENTOS_AUTH_MODE".to_string(),
            status: CheckStatus::Fail,
            detail: "production requires AGENTOS_AUTH_MODE=oidc; HS256 is limited to local development".to_string(),
            next_step: Some(
                "Set AGENTOS_AUTH_MODE=oidc and configure AGENTOS_OIDC_JWKS_URL, AGENTOS_OIDC_ISSUER, and AGENTOS_OIDC_AUDIENCE."
                    .to_string(),
            ),
        };
    }
    if mode == "oidc" {
        return check_oidc();
    }
    check_jwt_secret()
}

fn oidc_var_set(name: &str) -> bool {
    env::var(name)
        .ok()
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false)
}

fn check_oidc() -> Check {
    let missing: Vec<&str> = [
        "AGENTOS_OIDC_JWKS_URL",
        "AGENTOS_OIDC_ISSUER",
        "AGENTOS_OIDC_AUDIENCE",
    ]
    .into_iter()
    .filter(|name| !oidc_var_set(name))
    .collect();
    if !missing.is_empty() {
        return Check {
            name: "OIDC".to_string(),
            status: CheckStatus::Fail,
            detail: format!("missing {}", missing.join(", ")),
            next_step: Some(
                "Set AGENTOS_OIDC_JWKS_URL, AGENTOS_OIDC_ISSUER, and AGENTOS_OIDC_AUDIENCE. Do not export an HS256 secret for an OIDC deployment."
                    .to_string(),
            ),
        };
    }
    match crate::api::http::iam::validate_startup_auth_configuration() {
        Ok(()) => Check {
            name: "OIDC".to_string(),
            status: CheckStatus::Pass,
            detail: "JWKS URL, issuer, and audience are set (values not shown)".to_string(),
            next_step: None,
        },
        Err(error) => Check {
            name: "OIDC".to_string(),
            status: CheckStatus::Fail,
            detail: error,
            next_step: Some(
                "Fix the named OIDC setting. Use an HTTPS JWKS URL, except loopback HTTP in local development."
                    .to_string(),
            ),
        },
    }
}

const REDACTED_URL: &str = "(redacted URL)";

/// Strip secrets from a gateway URL before doctor prints it.
///
/// Userinfo, query, fragment, and path-parameter credentials such as
/// `;jsessionid=` are removed. Ordinary path segments stay visible. A string
/// that is not an `http`/`https` URL with a host is not printed verbatim:
/// userinfo is dropped at the last `@`, and anything that still cannot be
/// shown safely becomes a fixed placeholder.
pub fn redact_url_for_display(url: &str) -> String {
    let trimmed = url.trim();
    if let Ok(parsed) = reqwest::Url::parse(trimmed) {
        if matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some() {
            return display_http_url(parsed);
        }
    }
    redact_unparsed_url(trimmed)
}

fn display_http_url(mut parsed: reqwest::Url) -> String {
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_query(None);
    parsed.set_fragment(None);
    let path = strip_path_parameter_credentials(parsed.path());
    parsed.set_path(&path);
    parsed.to_string()
}

fn redact_unparsed_url(url: &str) -> String {
    let without_query = strip_query_and_fragment(url);
    if let Some(stripped) = strip_userinfo_at_last_at(without_query) {
        if stripped.is_empty() || stripped.contains('@') {
            return REDACTED_URL.to_string();
        }
        return strip_path_parameter_credentials(&stripped);
    }
    REDACTED_URL.to_string()
}

/// Drop `;name=value` path parameters so credentials such as `;jsessionid=`
/// are not printed. The ordinary path before each `;` stays visible.
fn strip_path_parameter_credentials(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            segment
                .split_once(';')
                .map(|(head, _)| head)
                .unwrap_or(segment)
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn strip_query_and_fragment(url: &str) -> &str {
    let without_fragment = url.split_once('#').map(|(head, _)| head).unwrap_or(url);
    without_fragment
        .split_once('?')
        .map(|(head, _)| head)
        .unwrap_or(without_fragment)
}

fn strip_userinfo_at_last_at(url: &str) -> Option<String> {
    let at = url.rfind('@')?;
    let rest = url[at + 1..].trim();
    if rest.is_empty() {
        return Some(String::new());
    }
    if let Some(scheme_end) = url.find("://") {
        if scheme_end < at {
            return Some(format!("{}://{rest}", &url[..scheme_end]));
        }
    }
    Some(rest.to_string())
}

fn port_in_use(addr: SocketAddr) -> bool {
    TcpListener::bind(addr).is_err()
}

fn health_ok(port: u16) -> bool {
    TcpStream::connect_timeout(
        &SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_millis(200),
    )
    .ok()
    .and_then(|_| ureq_health(port))
    .unwrap_or(false)
}

fn ureq_health(port: u16) -> Option<bool> {
    // Avoid adding an HTTP client dependency: a TCP connect is not enough to
    // know /health is 200, so use a tiny blocking request via curl when present.
    let output = ProcessCommand::new("curl")
        .args([
            "-s",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            "--max-time",
            "1",
            &format!("http://127.0.0.1:{port}/health"),
        ])
        .output()
        .ok()?;
    Some(output.status.success() && output.stdout == b"200")
}

fn check_http_port() -> Check {
    let port = match parse_http_listen_port(env::var("AGENT_OS_HTTP_PORT").ok().as_deref()) {
        Ok(port) => port,
        Err(error) => {
            return Check {
                name: "HTTP port".to_string(),
                status: CheckStatus::Fail,
                detail: error,
                next_step: Some(
                    "Set AGENT_OS_HTTP_PORT to an integer from 1 to 65535, or unset it to use 8080."
                        .to_string(),
                ),
            };
        }
    };
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    if !port_in_use(addr) {
        return Check {
            name: "HTTP port".to_string(),
            status: CheckStatus::Pass,
            detail: format!("{port} is free"),
            next_step: None,
        };
    }
    if health_ok(port) {
        Check {
            name: "HTTP port".to_string(),
            status: CheckStatus::Warn,
            detail: format!("{port} is already serving GET /health"),
            next_step: Some(
                "A Core process may already be running. Stop it before starting another, or set AGENT_OS_HTTP_PORT."
                    .to_string(),
            ),
        }
    } else {
        Check {
            name: "HTTP port".to_string(),
            status: CheckStatus::Fail,
            detail: format!("{port} is in use and did not return HTTP 200 from /health"),
            next_step: Some(
                "Free the port or set AGENT_OS_HTTP_PORT to a free port, then start Core again."
                    .to_string(),
            ),
        }
    }
}

fn check_grpc_port() -> Check {
    let addr_text = Settings::load()
        .ok()
        .map(|settings| settings.api.grpc_addr)
        .or_else(|| env::var("AGENT_OS_API_GRPC_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:50051".to_string());
    match parse_grpc_listen_addr(&addr_text) {
        Ok(addr) => {
            if port_in_use(addr) {
                Check {
                    name: "gRPC port".to_string(),
                    status: CheckStatus::Warn,
                    detail: format!("{addr} is already in use"),
                    next_step: Some(
                        "Stop the other listener or set AGENT_OS_API_GRPC_ADDR to a free address."
                            .to_string(),
                    ),
                }
            } else {
                Check {
                    name: "gRPC port".to_string(),
                    status: CheckStatus::Pass,
                    detail: format!("{addr} is free"),
                    next_step: None,
                }
            }
        }
        Err(error) => Check {
            name: "gRPC port".to_string(),
            status: CheckStatus::Fail,
            detail: error,
            next_step: Some(
                "Set api.grpc_addr or AGENT_OS_API_GRPC_ADDR to host:port, for example 127.0.0.1:50051."
                    .to_string(),
            ),
        },
    }
}

fn check_gateway() -> Check {
    let settings = Settings::load().ok();
    let base = env::var("AGENT_OS_GATEWAY_BASE_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            settings
                .as_ref()
                .map(|settings| settings.gateway.base_url.clone())
                .filter(|value| !value.trim().is_empty())
        });
    let key_set = env::var("AGENT_OS_GATEWAY_API_KEY")
        .ok()
        .map(|value| !value.trim().is_empty())
        .unwrap_or_else(|| {
            settings
                .as_ref()
                .map(|settings| !settings.gateway.api_key.trim().is_empty())
                .unwrap_or(false)
        });
    match (base, key_set) {
        (Some(url), true) => Check {
            name: "LLM gateway".to_string(),
            status: CheckStatus::Pass,
            detail: format!(
                "base_url is set ({}); API key is set (value not shown)",
                redact_url_for_display(&url)
            ),
            next_step: None,
        },
        _ => Check {
            name: "LLM gateway".to_string(),
            status: CheckStatus::Warn,
            detail: "gateway.base_url or gateway.api_key is empty; chat will fail closed with llm_not_configured".to_string(),
            next_step: Some(
                "For a no-key local trial run ./scripts/quickstart.sh (clearly labeled local echo model). For a real model, set AGENT_OS_GATEWAY_BASE_URL and AGENT_OS_GATEWAY_API_KEY."
                    .to_string(),
            ),
        },
    }
}

fn check_embedding() -> Check {
    let enabled = Settings::load()
        .ok()
        .map(|settings| settings.embedding.enabled)
        .unwrap_or(true);
    if !enabled {
        return Check {
            name: "embedding".to_string(),
            status: CheckStatus::Pass,
            detail: "disabled".to_string(),
            next_step: None,
        };
    }
    let reachable = TcpStream::connect_timeout(
        &SocketAddr::from(([127, 0, 0, 1], 11434)),
        Duration::from_millis(200),
    )
    .is_ok();
    if reachable {
        Check {
            name: "embedding".to_string(),
            status: CheckStatus::Pass,
            detail: "Ollama appears to be listening on 127.0.0.1:11434".to_string(),
            next_step: None,
        }
    } else {
        Check {
            name: "embedding".to_string(),
            status: CheckStatus::Warn,
            detail: "embedding is enabled and the default Ollama port 11434 is not reachable"
                .to_string(),
            next_step: Some(
                "Start Ollama, configure another embedding provider, or set AGENT_OS_EMBEDDING_ENABLED=false. Chat can still run; knowledge-base indexing cannot."
                    .to_string(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_is_serve() {
        assert_eq!(parse_args(["wild-agent-os-core"]).unwrap(), Command::Serve);
    }

    #[test]
    fn parse_help_flags() {
        assert_eq!(
            parse_args(["wild-agent-os-core", "--help"]).unwrap(),
            Command::Help
        );
        assert_eq!(
            parse_args(["wild-agent-os-core", "-h"]).unwrap(),
            Command::Help
        );
    }

    #[test]
    fn parse_doctor_json() {
        assert_eq!(
            parse_args(["wild-agent-os-core", "doctor", "--json"]).unwrap(),
            Command::Doctor { json: true }
        );
    }

    #[test]
    fn parse_healthcheck_stays_compatible() {
        assert_eq!(
            parse_args(["wild-agent-os-core", "healthcheck"]).unwrap(),
            Command::Healthcheck
        );
    }

    #[test]
    fn parse_unknown_argument_is_rejected() {
        let error = parse_args(["wild-agent-os-core", "--serve-please"]).unwrap_err();
        assert!(error.contains("unknown argument"));
        assert!(error.contains("--help"));
    }

    #[test]
    fn help_text_mentions_quickstart_and_jwt() {
        let text = help_text();
        assert!(text.contains("doctor"));
        assert!(text.contains("doctor --json"));
        assert!(text.contains("healthcheck"));
        assert!(text.contains("./scripts/quickstart.sh"));
        assert!(text.contains("make quickstart"));
        assert!(text.contains("./target/debug/wild-agent-os-core doctor"));
        assert!(text.contains("./scripts/mint_local_token.sh"));
        assert!(text.contains("AGENTOS_JWT_SECRET"));
    }

    #[test]
    fn jwt_secret_status_never_echoes_the_secret() {
        let secret = "super-secret-value-that-must-not-leak-012345";
        let check = jwt_secret_status(Some(secret));
        assert_eq!(check.status, CheckStatus::Pass);
        let rendered = format!("{check:?}");
        assert!(
            !rendered.contains(secret),
            "doctor JWT check debug output must not include the secret"
        );
        assert!(check.detail.contains("value not shown"));
    }

    #[test]
    fn jwt_secret_status_rejects_short_and_default_values() {
        assert_eq!(jwt_secret_status(None).status, CheckStatus::Fail);
        assert_eq!(
            jwt_secret_status(Some("too-short")).status,
            CheckStatus::Fail
        );
        assert_eq!(
            jwt_secret_status(Some("agentos-dev-secret-change-in-prod")).status,
            CheckStatus::Fail
        );
    }

    #[test]
    fn native_toolchain_requires_default_compiler_and_linker() {
        assert_eq!(
            classify_native_toolchain(true, true, true, true),
            CheckStatus::Pass
        );
        // CXX=g++ can compile while the default linker still cannot find libstdc++.
        assert_eq!(
            classify_native_toolchain(true, false, true, true),
            CheckStatus::Warn
        );
        assert_eq!(
            classify_native_toolchain(false, false, true, true),
            CheckStatus::Warn
        );
        assert_eq!(
            classify_native_toolchain(false, false, false, false),
            CheckStatus::Fail
        );
    }

    fn restore_env(name: &str, previous: Option<std::ffi::OsString>) {
        match previous {
            Some(value) => env::set_var(name, value),
            None => env::remove_var(name),
        }
    }

    #[test]
    fn doctor_oidc_mode_does_not_require_or_suggest_an_hs256_secret() {
        let _guard = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let names = [
            "AGENTOS_ENV",
            "AGENTOS_AUTH_MODE",
            "AGENTOS_JWT_SECRET",
            "AGENTOS_OIDC_JWKS_URL",
            "AGENTOS_OIDC_ISSUER",
            "AGENTOS_OIDC_AUDIENCE",
        ];
        let saved: Vec<_> = names
            .into_iter()
            .map(|name| (name, env::var_os(name)))
            .collect();

        env::remove_var("AGENTOS_ENV");
        env::set_var("AGENTOS_AUTH_MODE", "oidc");
        env::remove_var("AGENTOS_JWT_SECRET");
        env::remove_var("AGENTOS_OIDC_JWKS_URL");
        env::remove_var("AGENTOS_OIDC_ISSUER");
        env::remove_var("AGENTOS_OIDC_AUDIENCE");

        let unset = check_auth();
        assert_eq!(unset.status, CheckStatus::Fail);
        assert_eq!(unset.name, "OIDC");
        let unset_next = unset.next_step.clone().unwrap_or_default();
        assert!(unset_next.contains("AGENTOS_OIDC_JWKS_URL"));
        assert!(!unset_next.contains("AGENTOS_JWT_SECRET"));
        assert!(!unset.detail.contains("AGENTOS_JWT_SECRET"));

        env::set_var("AGENTOS_OIDC_JWKS_URL", "https://issuer.example.test/jwks");
        env::set_var("AGENTOS_OIDC_ISSUER", "https://issuer.example.test");
        env::set_var("AGENTOS_OIDC_AUDIENCE", "wild-agent-os");

        let ready = check_auth();
        assert_eq!(ready.status, CheckStatus::Pass);
        assert_eq!(ready.name, "OIDC");
        let rendered = format!("{ready:?}");
        assert!(!rendered.contains("AGENTOS_JWT_SECRET"));
        assert!(!rendered.to_ascii_lowercase().contains("export"));

        env::remove_var("AGENTOS_OIDC_AUDIENCE");
        let missing = check_auth();
        assert_eq!(missing.status, CheckStatus::Fail);
        assert!(missing.detail.contains("AGENTOS_OIDC_AUDIENCE"));
        let next = missing.next_step.unwrap_or_default();
        assert!(next.contains("AGENTOS_OIDC_AUDIENCE"));
        assert!(!next.contains("AGENTOS_JWT_SECRET"));
        assert!(!next.to_ascii_lowercase().contains("quickstart"));

        for (name, value) in saved {
            restore_env(name, value);
        }
    }

    #[test]
    fn doctor_redacts_gateway_url_userinfo() {
        let redacted = redact_url_for_display("https://alice:secret-pass@gateway.example.test/v1");
        assert!(
            !redacted.contains("secret-pass"),
            "redacted URL still contained a password"
        );
        assert!(
            !redacted.contains("alice"),
            "redacted URL still contained a username"
        );
        assert!(
            redacted.contains("gateway.example.test"),
            "redacted URL lost the gateway host"
        );
        assert_eq!(
            redact_url_for_display("https://gateway.example.test/v1"),
            "https://gateway.example.test/v1"
        );
        assert_eq!(
            redact_url_for_display("https://gateway.example.test/v1/chat"),
            "https://gateway.example.test/v1/chat"
        );
        let with_path_param = redact_url_for_display(
            "https://gateway.example.test/v1;jsessionid=session-secret/chat",
        );
        assert!(
            !with_path_param.contains("session-secret"),
            "path-parameter redaction still contained a session credential"
        );
        assert!(
            !with_path_param.contains("jsessionid"),
            "path-parameter redaction still contained a session parameter"
        );
        assert!(
            with_path_param.contains("/v1"),
            "path-parameter redaction lost the ordinary path"
        );
        assert!(
            with_path_param.contains("/chat"),
            "path-parameter redaction lost the ordinary path"
        );
        let fallback = redact_url_for_display("https://user:secret-pass@[invalid");
        assert!(
            !fallback.contains("secret-pass"),
            "unparsed URL redaction still contained a password"
        );

        let with_query = redact_url_for_display(
            "https://gateway.example.test/v1?api_key=secret-token&access_token=query-token",
        );
        assert!(
            !with_query.contains("secret-token"),
            "query redaction still contained a token"
        );
        assert!(
            !with_query.contains("query-token"),
            "query redaction still contained a token"
        );
        assert!(
            !with_query.contains("api_key"),
            "query redaction still contained a key parameter"
        );
        assert!(!with_query.contains('?'), "query redaction kept the query");
        assert!(
            with_query.contains("gateway.example.test"),
            "query redaction lost the gateway host"
        );

        let with_fragment =
            redact_url_for_display("https://gateway.example.test/v1#access_token=fragment-token");
        assert!(
            !with_fragment.contains("fragment-token"),
            "fragment redaction still contained a token"
        );
        assert!(
            !with_fragment.contains('#'),
            "fragment redaction kept the fragment"
        );
        assert!(
            with_fragment.contains("gateway.example.test"),
            "fragment redaction lost the gateway host"
        );

        let unparsed =
            redact_url_for_display("https://user:sec@ret-pass@[invalid?api_key=secret-token");
        assert!(
            !unparsed.contains("sec@ret-pass"),
            "unparsed URL redaction still contained a password"
        );
        assert!(
            !unparsed.contains("ret-pass"),
            "unparsed URL redaction still contained a password remainder"
        );
        assert!(
            !unparsed.contains("secret-token"),
            "unparsed URL redaction still contained a query token"
        );
        assert!(
            !unparsed.contains("user"),
            "unparsed URL redaction still contained a username"
        );

        let no_scheme = redact_url_for_display("alice:secret-pass@gateway.example.test/v1");
        assert!(
            !no_scheme.contains("secret-pass"),
            "no-scheme URL redaction still contained a password"
        );
        assert!(
            !no_scheme.contains("alice"),
            "no-scheme URL redaction still contained a username"
        );
        assert!(
            no_scheme.contains("gateway.example.test"),
            "no-scheme URL redaction lost the gateway host"
        );

        let no_scheme_path_param = redact_url_for_display(
            "alice:secret-pass@gateway.example.test/v1;jsessionid=session-secret",
        );
        assert!(
            !no_scheme_path_param.contains("session-secret"),
            "no-scheme path-parameter redaction still contained a session credential"
        );
        assert!(
            !no_scheme_path_param.contains("jsessionid"),
            "no-scheme path-parameter redaction still contained a session parameter"
        );
        assert!(
            no_scheme_path_param.contains("/v1"),
            "no-scheme path-parameter redaction lost the ordinary path"
        );

        let _guard = crate::api::http::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let saved: Vec<_> = ["AGENT_OS_GATEWAY_BASE_URL", "AGENT_OS_GATEWAY_API_KEY"]
            .into_iter()
            .map(|name| (name, env::var_os(name)))
            .collect();
        env::set_var(
            "AGENT_OS_GATEWAY_BASE_URL",
            "https://alice:secret-pass@gateway.example.test/v1;jsessionid=session-secret?api_key=secret-token#fragment-token",
        );
        env::set_var("AGENT_OS_GATEWAY_API_KEY", "test-gateway-key-not-a-secret");
        let gateway = check_gateway();
        assert_eq!(gateway.status, CheckStatus::Pass);
        assert!(
            !gateway.detail.contains("secret-pass"),
            "doctor gateway detail leaked URL userinfo"
        );
        assert!(
            !gateway.detail.contains("alice"),
            "doctor gateway detail leaked URL userinfo"
        );
        assert!(
            !gateway.detail.contains("secret-token"),
            "doctor gateway detail leaked a query token"
        );
        assert!(
            !gateway.detail.contains("fragment-token"),
            "doctor gateway detail leaked a fragment token"
        );
        assert!(
            !gateway.detail.contains("session-secret"),
            "doctor gateway detail leaked a path-parameter credential"
        );
        assert!(
            !gateway.detail.contains("jsessionid"),
            "doctor gateway detail leaked a path-parameter name"
        );
        assert!(gateway.detail.contains("gateway.example.test"));
        assert!(gateway.detail.contains("/v1"));
        for (name, value) in saved {
            restore_env(name, value);
        }
    }
}
