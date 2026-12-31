//! Reproducible runtime benchmark for Wild AgentOS.
//!
//! Measures cold start, health and invocation latency, concurrent create
//! throughput, process memory, storage growth, and estimated token counts for
//! golden evaluation fixtures. Does not call a model or use credentials.
//! Run through `scripts/bench_runtime.sh`.

use std::env;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use jsonwebtoken::{encode, EncodingKey, Header};
use serde::Serialize;
use serde_json::{json, Value};

const MICRO_CREATES: usize = 8;
const FULL_CREATES: usize = 40;
const MICRO_CONCURRENT: usize = 8;
const FULL_CONCURRENT: usize = 16;
const HEALTH_SAMPLES: usize = 30;

#[derive(Serialize)]
struct JwtClaims {
    sub: String,
    tenant_id: String,
    project_id: String,
    roles: Vec<String>,
    exp: usize,
}

#[derive(Serialize)]
struct LatencyPercentiles {
    unit: &'static str,
    samples: usize,
    p50: f64,
    p95: f64,
    p99: f64,
    min: f64,
    max: f64,
}

#[derive(Serialize)]
struct MachineSpec {
    os: String,
    arch: String,
    cpu_logical_cores: usize,
    cpu_model: Option<String>,
    memory_total_bytes: Option<u64>,
}

#[derive(Serialize)]
struct TokenCase {
    suite: String,
    id: String,
    chars: usize,
    est_tokens: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let micro = args.iter().any(|arg| arg == "--micro");
    let repo_root = repo_root();
    let requested_output = arg_value(&args, "--output").unwrap_or("target/runtime-perf-bench");
    let output_dir = prepare_output_dir(&repo_root, requested_output)?;
    remove_work_dir(&repo_root, requested_output)?;
    create_work_tree(&repo_root, requested_output)?;

    let server_bin = server_binary(&repo_root)?;
    let work = output_dir.join("work");

    let http_port = free_port()?;
    let grpc_port = free_port()?;
    let secret = "runtime-perf-bench-hs256-secret-32b";
    let log_path = work.join("server.log");
    let log = create_work_file(&repo_root, requested_output, "server.log")?;

    let cold_started = Instant::now();
    let mut child = Command::new(&server_bin)
        .current_dir(&repo_root)
        .env_clear()
        .env(
            "PATH",
            env::var("PATH").unwrap_or_else(|_| "/usr/bin".into()),
        )
        .env("HOME", work.join("home"))
        .env("RUST_LOG", "warn")
        .env("AGENTOS_JWT_SECRET", secret)
        .env("AGENTOS_AUTH_MODE", "hs256")
        .env("AGENTOS_DATA_DIR", work.join("data"))
        .env("AGENT_OS_HTTP_PORT", http_port.to_string())
        .env("AGENT_OS_API_GRPC_ADDR", format!("127.0.0.1:{grpc_port}"))
        .env("AGENT_OS_OUTPUT_DIRECTORY", work.join("output"))
        .env("AGENT_OS_MEMORY_L0_PATH", work.join("l0"))
        .env("AGENTOS_INVOCATION_EXECUTION_ENABLED", "true")
        .env("AGENTOS_INVOCATION_MAX_ACTIVE", "256")
        .env("AGENTOS_INVOCATION_MAX_RUNNING_GLOBAL", "64")
        .env("AGENTOS_INVOCATION_MAX_RUNNING_PER_TENANT", "64")
        .env("AGENTOS_INVOCATION_MAX_RUNNING_PER_SCOPE", "64")
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log))
        .spawn()?;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let health_url = format!("http://127.0.0.1:{http_port}/health");
    if let Err(error) = wait_for_health(&client, &health_url, &mut child, &log_path).await {
        let _ = child.kill();
        return Err(error);
    }
    let cold_start_ms = cold_started.elapsed().as_secs_f64() * 1000.0;
    let rss_after_ready = proc_status_bytes(child.id(), "VmRSS");

    let mut health_samples = Vec::with_capacity(HEALTH_SAMPLES);
    for _ in 0..HEALTH_SAMPLES {
        let started = Instant::now();
        let status = client.get(&health_url).send().await?.status();
        if !status.is_success() {
            let _ = child.kill();
            return Err(format!("health returned {status}").into());
        }
        health_samples.push(started.elapsed().as_secs_f64() * 1000.0);
    }

    let token = mint_jwt(secret)?;
    let creates = if micro { MICRO_CREATES } else { FULL_CREATES };
    let data_before = directory_size(&work.join("data"))?;
    let mut create_samples = Vec::with_capacity(creates);
    let mut get_samples = Vec::with_capacity(creates);
    let mut cancel_samples = Vec::with_capacity(creates);
    let mut live_ids = Vec::with_capacity(creates);
    // Uncancelled creates keep the execution bridge writing, matching the
    // baseline sample and the SSE poll load on the store.
    for i in 0..creates {
        let started = Instant::now();
        let response = client
            .post(format!("http://127.0.0.1:{http_port}/v1/invocations"))
            .bearer_auth(&token)
            .json(&json!({"prompt": format!("runtime bench invocation {i}")}))
            .send()
            .await?;
        let status = response.status();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if status.as_u16() != 202 && status.as_u16() != 200 {
            let _ = child.kill();
            return Err(format!("create failed {status} {body}").into());
        }
        create_samples.push(started.elapsed().as_secs_f64() * 1000.0);
        let id = body
            .get("id")
            .and_then(Value::as_str)
            .ok_or("create response missing id")?
            .to_string();
        live_ids.push(id.clone());
        let started = Instant::now();
        let get = client
            .get(format!("http://127.0.0.1:{http_port}/v1/invocations/{id}"))
            .bearer_auth(&token)
            .send()
            .await?;
        if !get.status().is_success() {
            let _ = child.kill();
            return Err(format!("get failed {}", get.status()).into());
        }
        get_samples.push(started.elapsed().as_secs_f64() * 1000.0);
    }

    let concurrent = if micro {
        MICRO_CONCURRENT
    } else {
        FULL_CONCURRENT
    };
    let conc_started = Instant::now();
    let mut tasks = Vec::with_capacity(concurrent);
    for i in 0..concurrent {
        let client = client.clone();
        let token = token.clone();
        tasks.push(tokio::spawn(async move {
            let response = client
                .post(format!("http://127.0.0.1:{http_port}/v1/invocations"))
                .bearer_auth(token)
                .json(&json!({"prompt": format!("concurrent {i}")}))
                .send()
                .await?;
            let status = response.status().as_u16();
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let id = body.get("id").and_then(Value::as_str).map(str::to_string);
            Ok::<_, reqwest::Error>((status, id))
        }));
    }
    let mut conc_ok = 0usize;
    for task in tasks {
        match task.await {
            Ok(Ok((status, id))) if status == 202 || status == 200 => {
                conc_ok += 1;
                if let Some(id) = id {
                    live_ids.push(id);
                }
            }
            _ => {}
        }
    }
    let conc_elapsed = conc_started.elapsed().as_secs_f64();

    if let Err(error) =
        wait_for_terminal(&client, http_port, &token, &live_ids, &mut child, &log_path).await
    {
        let _ = child.kill();
        return Err(error);
    }

    // Create+cancel measures the store update path after the earlier
    // executions have finished writing.
    for i in 0..creates {
        let response = client
            .post(format!("http://127.0.0.1:{http_port}/v1/invocations"))
            .bearer_auth(&token)
            .json(&json!({"prompt": format!("runtime bench cancel {i}")}))
            .send()
            .await?;
        let status = response.status();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if status.as_u16() != 202 && status.as_u16() != 200 {
            let _ = child.kill();
            return Err(format!("cancel-loop create failed {status} {body}").into());
        }
        let id = body
            .get("id")
            .and_then(Value::as_str)
            .ok_or("create response missing id")?;
        let started = Instant::now();
        let cancel = client
            .post(format!(
                "http://127.0.0.1:{http_port}/v1/invocations/{id}/cancel"
            ))
            .bearer_auth(&token)
            .send()
            .await?;
        let cancel_status = cancel.status().as_u16();
        if cancel_status != 200 && cancel_status != 202 {
            let body = cancel.text().await.unwrap_or_default();
            let _ = child.kill();
            return Err(format!("cancel/update failed {cancel_status} {body}").into());
        }
        cancel_samples.push(started.elapsed().as_secs_f64() * 1000.0);
    }

    let created_total = creates + creates + conc_ok;
    let data_after = directory_size(&work.join("data"))?;
    let invocations_bytes = fs::metadata(work.join("data").join("invocations.json"))
        .map(|meta| meta.len())
        .unwrap_or(0);
    let rss_after_load = proc_status_bytes(child.id(), "VmRSS");
    let peak_rss = proc_status_bytes(child.id(), "VmHWM");

    let _ = child.kill();
    let _ = child.wait();

    let golden = golden_token_usage(&repo_root)?;
    let report = json!({
        "benchmark": "wild-agentos-runtime-perf",
        "schema_version": 1,
        "profile": if micro { "ci-micro" } else { "runtime-local" },
        "machine": machine_spec(),
        "server_binary": server_bin.display().to_string(),
        "cold_start_ms": cold_start_ms,
        "latency_ms": {
            "health": percentiles(health_samples),
            "invocation_create": percentiles(create_samples),
            "invocation_get": percentiles(get_samples),
            "invocation_cancel": percentiles(cancel_samples),
        },
        "concurrent": {
            "requests": concurrent,
            "ok": conc_ok,
            "elapsed_s": conc_elapsed,
            "throughput_rps": if conc_elapsed > 0.0 { conc_ok as f64 / conc_elapsed } else { 0.0 },
        },
        "memory": {
            "rss_bytes_after_ready": rss_after_ready,
            "rss_bytes_after_load": rss_after_load,
            "peak_rss_bytes": peak_rss,
        },
        "storage": {
            "data_dir_bytes_before": data_before,
            "data_dir_bytes_after": data_after,
            "invocations_json_bytes": invocations_bytes,
            "created": created_total,
            "invocations_json_bytes_per_invocation": if created_total > 0 { invocations_bytes as f64 / created_total as f64 } else { 0.0 },
            "data_dir_growth_bytes": data_after.saturating_sub(data_before),
            "data_dir_growth_per_invocation": if created_total > 0 { (data_after.saturating_sub(data_before)) as f64 / created_total as f64 } else { 0.0 },
        },
        "golden_token_usage": {
            "estimator": "ceil(chars/4); offline golden fixtures, no live model",
            "cases": golden,
            "total_est_tokens": golden.iter().map(|case| case.est_tokens).sum::<usize>(),
        },
        "output_dir": output_dir.display().to_string(),
    });

    write_output_file(
        &repo_root,
        requested_output,
        "report.json",
        &format!("{}\n", serde_json::to_string_pretty(&report)?),
    )?;
    write_output_file(
        &repo_root,
        requested_output,
        "report.md",
        &markdown_report(&report),
    )?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn mint_jwt(secret: &str) -> Result<String, Box<dyn std::error::Error>> {
    let claims = JwtClaims {
        sub: "bench-actor".into(),
        tenant_id: "bench-tenant".into(),
        project_id: "bench-project".into(),
        roles: Vec::new(),
        exp: (jiff::Timestamp::now().as_second() as usize) + 3600,
    };
    let key = EncodingKey::from_secret(secret.as_bytes())?;
    Ok(encode(&Header::default(), &claims, &key)?)
}

async fn wait_for_terminal(
    client: &reqwest::Client,
    http_port: u16,
    token: &str,
    ids: &[String],
    child: &mut Child,
    log_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = child.try_wait()? {
            return Err(format!(
                "server exited while waiting for invocations ({status}): {}",
                tail_log(log_path)
            )
            .into());
        }
        let mut pending = 0usize;
        for id in ids {
            let response = client
                .get(format!("http://127.0.0.1:{http_port}/v1/invocations/{id}"))
                .bearer_auth(token)
                .send()
                .await?;
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let state = body.get("state").and_then(Value::as_str).unwrap_or("");
            if !matches!(state, "succeeded" | "failed" | "cancelled") {
                pending += 1;
            }
        }
        if pending == 0 {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(
                format!("{pending} invocations still non-terminal after settle wait").into(),
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_health(
    client: &reqwest::Client,
    url: &str,
    child: &mut Child,
    log_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            return Err(format!(
                "server exited before /health ({status}): {}",
                tail_log(log_path)
            )
            .into());
        }
        if let Ok(response) = client.get(url).send().await {
            if response.status().is_success() {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(format!("server did not become ready: {}", tail_log(log_path)).into())
}

fn golden_token_usage(repo_root: &Path) -> Result<Vec<TokenCase>, Box<dyn std::error::Error>> {
    let golden = repo_root.join("evals/golden");
    let mut cases = Vec::new();
    let plans: Value = serde_json::from_slice(&fs::read(golden.join("agent-plans.json"))?)?;
    if let Some(items) = plans.get("cases").and_then(Value::as_array) {
        for case in items {
            let id = case.get("id").and_then(Value::as_str).unwrap_or("unknown");
            let text = case.get("input").and_then(Value::as_str).unwrap_or("");
            cases.push(token_case("agent-plans", id, text));
        }
    }
    let skill: Value = serde_json::from_slice(&fs::read(golden.join("skill-markdown.json"))?)?;
    cases.push(token_case(
        "skill-markdown",
        skill.get("id").and_then(Value::as_str).unwrap_or("skill"),
        skill.get("input").and_then(Value::as_str).unwrap_or(""),
    ));
    let action: Value = serde_json::from_slice(&fs::read(golden.join("action-invocation.json"))?)?;
    let dry = action
        .pointer("/dry_run/request")
        .cloned()
        .unwrap_or(Value::Null);
    let dry_text = serde_json::to_string(&dry)?;
    cases.push(token_case(
        "action-invocation",
        action
            .pointer("/dry_run/id")
            .and_then(Value::as_str)
            .unwrap_or("dry-run"),
        &dry_text,
    ));
    let tools: Value = serde_json::from_slice(&fs::read(golden.join("tool-selection.json"))?)?;
    if let Some(items) = tools.get("cases").and_then(Value::as_array) {
        for case in items {
            let id = case.get("id").and_then(Value::as_str).unwrap_or("unknown");
            let task = case.get("task").and_then(Value::as_str).unwrap_or("");
            let context = case.get("context").and_then(Value::as_str).unwrap_or("");
            cases.push(token_case(
                "tool-selection",
                id,
                &format!("{task}\n{context}"),
            ));
        }
    }
    Ok(cases)
}

fn token_case(suite: &str, id: &str, text: &str) -> TokenCase {
    TokenCase {
        suite: suite.to_string(),
        id: id.to_string(),
        chars: text.chars().count(),
        est_tokens: estimate_tokens(text),
    }
}

fn estimate_tokens(text: &str) -> usize {
    if text.is_empty() {
        0
    } else {
        text.chars().count().div_ceil(4)
    }
}

fn percentiles(mut samples: Vec<f64>) -> LatencyPercentiles {
    samples.sort_by(f64::total_cmp);
    let at = |percentile: f64| {
        let index = ((samples.len() as f64 * percentile).ceil() as usize).saturating_sub(1);
        samples[index.min(samples.len().saturating_sub(1))]
    };
    LatencyPercentiles {
        unit: "milliseconds",
        samples: samples.len(),
        p50: at(0.50),
        p95: at(0.95),
        p99: at(0.99),
        min: *samples.first().unwrap_or(&0.0),
        max: *samples.last().unwrap_or(&0.0),
    }
}

fn machine_spec() -> MachineSpec {
    MachineSpec {
        os: format!("{} {}", env::consts::OS, env::consts::FAMILY),
        arch: env::consts::ARCH.to_string(),
        cpu_logical_cores: std::thread::available_parallelism().map_or(0, usize::from),
        cpu_model: fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|cpuinfo| {
                cpuinfo.lines().find_map(|line| {
                    line.strip_prefix("model name\t: ")
                        .or_else(|| line.strip_prefix("Hardware\t: "))
                        .map(str::to_owned)
                })
            }),
        memory_total_bytes: fs::read_to_string("/proc/meminfo").ok().and_then(|info| {
            info.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                if key == "MemTotal" {
                    value
                        .split_whitespace()
                        .next()?
                        .parse::<u64>()
                        .ok()
                        .map(|kb| kb * 1024)
                } else {
                    None
                }
            })
        }),
    }
}

fn proc_status_bytes(pid: u32, field: &str) -> Option<u64> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        if key == field {
            value
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
                .map(|kb| kb * 1024)
        } else {
            None
        }
    })
}

fn directory_size(path: &Path) -> Result<u64, std::io::Error> {
    if !path.exists() {
        return Ok(0);
    }
    fs::read_dir(path)?.try_fold(0, |total, entry| {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            Ok(total + directory_size(&entry.path())?)
        } else {
            Ok(total + metadata.len())
        }
    })
}

fn free_port() -> Result<u16, std::io::Error> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn repo_root() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    fs::canonicalize(&manifest).unwrap_or(manifest)
}

fn strip_trailing_slashes(raw: &str) -> &str {
    let mut trimmed = raw;
    while trimmed.len() > 1 && trimmed.ends_with('/') {
        trimmed = &trimmed[..trimmed.len() - 1];
    }
    trimmed
}

fn checked_parts(raw: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let raw = strip_trailing_slashes(raw);
    if raw.is_empty() {
        return Err("output path is empty".into());
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        return Err("output path must be relative and below target/".into());
    }
    if raw.contains("..") {
        return Err("output path must not contain ..".into());
    }
    if path.components().any(|component| {
        matches!(
            component,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    }) {
        return Err("output path must not contain ..".into());
    }
    let parts: Vec<String> = path
        .components()
        .map(|component| match component {
            Component::Normal(name) => Ok(name.to_string_lossy().into_owned()),
            _ => Err("output path must resolve below the repository target/ directory"),
        })
        .collect::<Result<_, _>>()?;
    if parts.len() < 2 || parts[0] != "target" {
        return Err("output path must resolve below the repository target/ directory".into());
    }
    Ok(parts)
}

#[cfg(unix)]
mod dirfd {
    use super::*;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::{FromRawFd, RawFd};

    fn c_name(name: &[u8]) -> Result<CString, Box<dyn std::error::Error>> {
        CString::new(name).map_err(|_| "output path contains an interior NUL".into())
    }

    fn open_dir_nofollow(
        parent: Option<RawFd>,
        name: &Path,
    ) -> Result<RawFd, Box<dyn std::error::Error>> {
        let c_name = CString::new(name.as_os_str().as_bytes())
            .map_err(|_| "output path contains an interior NUL")?;
        let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let fd = unsafe {
            match parent {
                Some(parent) => libc::openat(parent, c_name.as_ptr(), flags),
                None => libc::open(c_name.as_ptr(), flags),
            }
        };
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            if matches!(
                error.raw_os_error(),
                Some(libc::ELOOP) | Some(libc::ENOTDIR)
            ) {
                return Err("output path must not contain a symlink".into());
            }
            return Err(error.into());
        }
        Ok(fd)
    }

    fn close_fds(fds: &[RawFd]) {
        for fd in fds {
            unsafe {
                libc::close(*fd);
            }
        }
    }

    fn mkdir_at(parent: RawFd, name: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
        let c_name = c_name(name)?;
        let rc = unsafe { libc::mkdirat(parent, c_name.as_ptr(), 0o755) };
        if rc == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            return Ok(());
        }
        Err(error.into())
    }

    fn open_or_create_dir(parent: RawFd, name: &str) -> Result<RawFd, Box<dyn std::error::Error>> {
        match open_dir_nofollow(Some(parent), Path::new(name)) {
            Ok(fd) => Ok(fd),
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
            {
                mkdir_at(parent, name.as_bytes())?;
                open_dir_nofollow(Some(parent), Path::new(name))
            }
            Err(error) => Err(error),
        }
    }

    pub fn prepare_output_dir(
        repo_root: &Path,
        raw: &str,
    ) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let parts = checked_parts(raw)?;
        let mut fds = vec![open_dir_nofollow(None, repo_root)?];
        let result = (|| {
            for part in &parts {
                let fd = open_or_create_dir(*fds.last().unwrap(), part)?;
                fds.push(fd);
            }
            Ok(repo_root.join(parts.iter().collect::<PathBuf>()))
        })();
        close_fds(&fds);
        result
    }

    fn stat_at(parent: RawFd, name: &[u8]) -> Result<libc::stat, Box<dyn std::error::Error>> {
        let c_name = c_name(name)?;
        let mut info = unsafe { std::mem::zeroed::<libc::stat>() };
        let rc = unsafe {
            libc::fstatat(
                parent,
                c_name.as_ptr(),
                &mut info,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(info)
    }

    fn remove_at(parent: RawFd, name: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
        let info = stat_at(parent, name)?;
        let c_name = c_name(name)?;
        if (info.st_mode & libc::S_IFMT) != libc::S_IFDIR {
            let rc = unsafe { libc::unlinkat(parent, c_name.as_ptr(), 0) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            return Ok(());
        }
        let child = open_dir_nofollow(Some(parent), Path::new(std::ffi::OsStr::from_bytes(name)))?;
        let dir = unsafe { libc::fdopendir(child) };
        if dir.is_null() {
            unsafe {
                libc::close(child);
            }
            return Err(std::io::Error::last_os_error().into());
        }
        let mut names = Vec::new();
        loop {
            let entry = unsafe { libc::readdir(dir) };
            if entry.is_null() {
                break;
            }
            let raw = unsafe { std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()) };
            let bytes = raw.to_bytes();
            if bytes != b"." && bytes != b".." {
                names.push(bytes.to_vec());
            }
        }
        for entry in &names {
            if let Err(error) = remove_at(child, entry) {
                unsafe {
                    libc::closedir(dir);
                }
                return Err(error);
            }
        }
        unsafe {
            libc::closedir(dir);
        }
        let rc = unsafe { libc::unlinkat(parent, c_name.as_ptr(), libc::AT_REMOVEDIR) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
    }

    pub fn remove_work_dir(repo_root: &Path, raw: &str) -> Result<(), Box<dyn std::error::Error>> {
        let parts = checked_parts(raw)?;
        let mut fds = vec![open_dir_nofollow(None, repo_root)?];
        let result = (|| {
            for part in &parts {
                fds.push(open_dir_nofollow(
                    Some(*fds.last().unwrap()),
                    Path::new(part),
                )?);
            }
            let parent = *fds.last().unwrap();
            match stat_at(parent, b"work") {
                Ok(info) if (info.st_mode & libc::S_IFMT) == libc::S_IFLNK => {
                    Err("output path must not contain a symlink".into())
                }
                Ok(_) => rename_and_remove(parent, b"work"),
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
                {
                    Ok(())
                }
                Err(error) => Err(error),
            }
        })();
        close_fds(&fds);
        result
    }

    fn rename_and_remove(parent: RawFd, name: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
        let from = c_name(name)?;
        for attempt in 0..32 {
            let temporary = format!(
                ".perf-delete-{}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_nanos())
                    .unwrap_or(0),
                attempt
            );
            if stat_at(parent, temporary.as_bytes()).is_ok() {
                continue;
            }
            let to = c_name(temporary.as_bytes())?;
            let rc = unsafe {
                libc::renameat2(
                    parent,
                    from.as_ptr(),
                    parent,
                    to.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            };
            if rc == 0 {
                return remove_at(parent, temporary.as_bytes());
            }
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(error.into());
        }
        Err("could not allocate a unique delete name".into())
    }

    fn open_output_dir(repo_root: &Path, raw: &str) -> Result<RawFd, Box<dyn std::error::Error>> {
        let parts = checked_parts(raw)?;
        let mut fds = vec![open_dir_nofollow(None, repo_root)?];
        let result = (|| {
            for part in &parts {
                fds.push(open_dir_nofollow(
                    Some(*fds.last().unwrap()),
                    Path::new(part),
                )?);
            }
            Ok(*fds.last().unwrap())
        })();
        if result.is_err() {
            close_fds(&fds);
        } else {
            for fd in &fds[..fds.len() - 1] {
                unsafe {
                    libc::close(*fd);
                }
            }
        }
        result
    }

    pub fn create_work_tree(repo_root: &Path, raw: &str) -> Result<(), Box<dyn std::error::Error>> {
        let output_fd = open_output_dir(repo_root, raw)?;
        let result = (|| {
            mkdir_at(output_fd, b"work")?;
            let work_fd = open_dir_nofollow(Some(output_fd), Path::new("work"))?;
            let created = (|| {
                for name in ["home", "data", "l0", "output"] {
                    mkdir_at(work_fd, name.as_bytes())?;
                    let child = open_dir_nofollow(Some(work_fd), Path::new(name))?;
                    unsafe {
                        libc::close(child);
                    }
                }
                Ok(())
            })();
            unsafe {
                libc::close(work_fd);
            }
            created
        })();
        unsafe {
            libc::close(output_fd);
        }
        result
    }

    pub fn create_work_file(
        repo_root: &Path,
        raw: &str,
        relative: &str,
    ) -> Result<fs::File, Box<dyn std::error::Error>> {
        let output_fd = open_output_dir(repo_root, raw)?;
        let result = (|| {
            let work_fd = open_dir_nofollow(Some(output_fd), Path::new("work"))?;
            let c_name = c_name(relative.as_bytes())?;
            let fd = unsafe {
                libc::openat(
                    work_fd,
                    c_name.as_ptr(),
                    libc::O_WRONLY
                        | libc::O_CREAT
                        | libc::O_TRUNC
                        | libc::O_NOFOLLOW
                        | libc::O_CLOEXEC,
                    0o644,
                )
            };
            unsafe {
                libc::close(work_fd);
            }
            if fd < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            Ok(unsafe { fs::File::from_raw_fd(fd) })
        })();
        unsafe {
            libc::close(output_fd);
        }
        result
    }

    pub fn write_output_file(
        repo_root: &Path,
        raw: &str,
        name: &str,
        contents: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write;
        let output_fd = open_output_dir(repo_root, raw)?;
        let result = (|| {
            let c_name = c_name(name.as_bytes())?;
            let fd = unsafe {
                libc::openat(
                    output_fd,
                    c_name.as_ptr(),
                    libc::O_WRONLY
                        | libc::O_CREAT
                        | libc::O_TRUNC
                        | libc::O_NOFOLLOW
                        | libc::O_CLOEXEC,
                    0o644,
                )
            };
            if fd < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            let mut file = unsafe { fs::File::from_raw_fd(fd) };
            file.write_all(contents.as_bytes())?;
            Ok(())
        })();
        unsafe {
            libc::close(output_fd);
        }
        result
    }
}

#[cfg(unix)]
fn prepare_output_dir(repo_root: &Path, raw: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    dirfd::prepare_output_dir(repo_root, raw)
}

#[cfg(unix)]
fn remove_work_dir(repo_root: &Path, raw: &str) -> Result<(), Box<dyn std::error::Error>> {
    dirfd::remove_work_dir(repo_root, raw)
}

#[cfg(unix)]
fn create_work_tree(repo_root: &Path, raw: &str) -> Result<(), Box<dyn std::error::Error>> {
    dirfd::create_work_tree(repo_root, raw)
}

#[cfg(unix)]
fn create_work_file(
    repo_root: &Path,
    raw: &str,
    relative: &str,
) -> Result<fs::File, Box<dyn std::error::Error>> {
    dirfd::create_work_file(repo_root, raw, relative)
}

#[cfg(unix)]
fn write_output_file(
    repo_root: &Path,
    raw: &str,
    name: &str,
    contents: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    dirfd::write_output_file(repo_root, raw, name, contents)
}

#[cfg(not(unix))]
fn prepare_output_dir(
    _repo_root: &Path,
    _raw: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    Err("safe output directories require openat with O_NOFOLLOW".into())
}

#[cfg(not(unix))]
fn remove_work_dir(_repo_root: &Path, _raw: &str) -> Result<(), Box<dyn std::error::Error>> {
    Err("safe output directories require openat with O_NOFOLLOW".into())
}

#[cfg(not(unix))]
fn create_work_tree(_repo_root: &Path, _raw: &str) -> Result<(), Box<dyn std::error::Error>> {
    Err("safe output directories require openat with O_NOFOLLOW".into())
}

#[cfg(not(unix))]
fn create_work_file(
    _repo_root: &Path,
    _raw: &str,
    _relative: &str,
) -> Result<fs::File, Box<dyn std::error::Error>> {
    Err("safe output directories require openat with O_NOFOLLOW".into())
}

#[cfg(not(unix))]
fn write_output_file(
    _repo_root: &Path,
    _raw: &str,
    _name: &str,
    _contents: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    Err("safe output directories require openat with O_NOFOLLOW".into())
}

fn server_binary(repo_root: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
    if let Ok(path) = env::var("AGENTOS_PERF_SERVER_BIN") {
        return Ok(PathBuf::from(path));
    }
    let mut candidates = Vec::new();
    if let Ok(current) = env::current_exe() {
        if let Some(dir) = current.parent() {
            candidates.push(dir.join("wild-agent-os-core"));
        }
    }
    candidates.push(repo_root.join("target/release/wild-agent-os-core"));
    candidates.push(repo_root.join("target/debug/wild-agent-os-core"));
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .ok_or_else(|| "wild-agent-os-core binary not found; build it first".into())
}

fn tail_log(path: &Path) -> String {
    let Ok(file) = fs::File::open(path) else {
        return String::new();
    };
    let lines: Vec<String> = BufReader::new(file).lines().map_while(Result::ok).collect();
    lines
        .into_iter()
        .rev()
        .take(20)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n")
}

fn arg_value<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.windows(2)
        .find_map(|pair| (pair[0] == name).then_some(pair[1].as_str()))
}

fn markdown_report(report: &Value) -> String {
    let latency = &report["latency_ms"];
    let line = |name: &str| {
        let metric = &latency[name];
        format!(
            "| {name} | {:.3} | {:.3} | {:.3} | {} |\n",
            metric["p50"].as_f64().unwrap_or_default(),
            metric["p95"].as_f64().unwrap_or_default(),
            metric["p99"].as_f64().unwrap_or_default(),
            metric["samples"].as_u64().unwrap_or_default()
        )
    };
    format!(
        "# Runtime performance benchmark\n\n\
This is a measured run from this machine. It is not a speedup claim.\n\n\
- Profile: `{}`\n\
- Cold start: {:.1} ms\n\
- Concurrent create throughput: {:.2} req/s\n\
- RSS after ready: {} bytes\n\
- Invocations JSON bytes / invocation: {:.1}\n\
- Golden estimated tokens: {}\n\n\
## Latency (milliseconds)\n\n\
| Metric | p50 | p95 | p99 | Samples |\n|---|---:|---:|---:|---:|\n{}{}{}{}\n",
        report["profile"].as_str().unwrap_or("unknown"),
        report["cold_start_ms"].as_f64().unwrap_or_default(),
        report["concurrent"]["throughput_rps"]
            .as_f64()
            .unwrap_or_default(),
        report["memory"]["rss_bytes_after_ready"]
            .as_u64()
            .unwrap_or(0),
        report["storage"]["invocations_json_bytes_per_invocation"]
            .as_f64()
            .unwrap_or_default(),
        report["golden_token_usage"]["total_est_tokens"]
            .as_u64()
            .unwrap_or(0),
        line("health"),
        line("invocation_create"),
        line("invocation_get"),
        line("invocation_cancel"),
    )
}
