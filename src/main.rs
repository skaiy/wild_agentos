use wild_agent_os_core::api::grpc::auth::jwt_interceptor;
use wild_agent_os_core::api::grpc::server::seapp::se_kernel_service_server::SeKernelServiceServer;
use wild_agent_os_core::api::grpc::server::AgentOSService;
use wild_agent_os_core::cli::{self, Command};
use wild_agent_os_core::config::settings::{
    parse_grpc_listen_addr, parse_http_listen_port, Settings,
};
use wild_agent_os_core::utils::data_paths::migrate_legacy_home_data;
use wild_agent_os_core::utils::init_logging;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

const SHUTDOWN_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};

        let mut interrupt = signal(SignalKind::interrupt()).expect("install SIGINT handler");
        let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = interrupt.recv() => tracing::info!("received SIGINT"),
            _ = terminate.recv() => tracing::info!("received SIGTERM"),
        }
    }

    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl-C handler");
        tracing::info!("received Ctrl-C");
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match cli::parse_args(std::env::args()) {
        Ok(Command::Help) => {
            print!("{}", cli::help_text());
            return Ok(());
        }
        Ok(Command::Doctor { json }) => {
            let report = cli::run_doctor();
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).unwrap_or_else(|_| {
                        "{\"ok\":false,\"error\":\"failed to serialize doctor report\"}".to_string()
                    })
                );
            } else {
                print!("{}", report.render_text());
            }
            std::process::exit(report.exit_code());
        }
        Ok(Command::Healthcheck) => {
            // Container health probe (no shell/curl in the runtime image).
            // Handled before any configuration or secret is read.
            std::process::exit(wild_agent_os_core::utils::healthcheck::run().await);
        }
        Ok(Command::Serve) => {}
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    }

    if let Err(error) = wild_agent_os_core::api::http::iam::validate_startup_auth_configuration() {
        eprintln!("Authentication configuration error: {error}");
        eprintln!(
            "Next step: {}",
            wild_agent_os_core::api::http::iam::startup_auth_failure_next_step(&error)
        );
        std::process::exit(1);
    }

    if let Err(e) = migrate_legacy_home_data() {
        eprintln!("Warning: legacy data directory migration skipped: {}", e);
    }

    let settings = match Settings::load() {
        Ok(settings) => settings,
        Err(error) if Settings::development_config_fallback_enabled() => {
            eprintln!(
                "Development configuration fallback enabled; failed to load configuration ({error}), using defaults"
            );
            Settings::default()
        }
        Err(error) => {
            eprintln!("Configuration load error: {error}");
            eprintln!(
                "Refusing to start with defaults. Fix the named field in config.yaml, \
                 data/config_override.json, or the matching AGENT_OS_* variable. \
                 For local development only, set AGENT_OS_CONFIG_PROFILE=development \
                 or AGENT_OS_ALLOW_DEFAULT_CONFIG=true. Run `wild-agent-os-core doctor` \
                 for a fuller check."
            );
            std::process::exit(1);
        }
    };

    let _logging_guard = init_logging(&settings.logging);

    if let Err(e) = settings.validate() {
        eprintln!("Configuration error: {e}");
        eprintln!(
            "Next step: fix the named field in config.yaml or the matching AGENT_OS_* variable, \
             then re-run. `wild-agent-os-core doctor` reports the same validation."
        );
        std::process::exit(1);
    }

    let http_port =
        match parse_http_listen_port(std::env::var("AGENT_OS_HTTP_PORT").ok().as_deref()) {
            Ok(port) => port,
            Err(error) => {
                eprintln!("Configuration error: {error}");
                eprintln!(
                    "Next step: set AGENT_OS_HTTP_PORT to an integer from 1 to 65535, \
                     or unset it to listen on 8080. Then start Core again."
                );
                std::process::exit(1);
            }
        };

    if let Err(error) = std::fs::create_dir_all(&settings.output.directory) {
        eprintln!(
            "Configuration error: cannot create output.directory {:?}: {error}",
            settings.output.directory
        );
        eprintln!(
            "Next step: set output.directory or AGENT_OS_OUTPUT_DIRECTORY to a writable path."
        );
        std::process::exit(1);
    }
    if let Err(error) = std::fs::create_dir_all(&settings.memory.l0.path) {
        eprintln!(
            "Configuration error: cannot create memory.l0.path {:?}: {error}",
            settings.memory.l0.path
        );
        eprintln!(
            "Next step: set memory.l0.path or AGENT_OS_MEMORY_L0_PATH to a writable directory."
        );
        std::process::exit(1);
    }

    let addr = match parse_grpc_listen_addr(&settings.api.grpc_addr) {
        Ok(addr) => addr,
        Err(error) => {
            eprintln!("Configuration error: {error}");
            eprintln!(
                "Next step: set api.grpc_addr or AGENT_OS_API_GRPC_ADDR to host:port, \
                 for example 127.0.0.1:50051."
            );
            std::process::exit(1);
        }
    };
    let shutdown = CancellationToken::new();
    let agent_os_service = AgentOSService::new_with_shutdown(settings, shutdown.clone())
        .map_err(Box::<dyn std::error::Error>::from)?;

    // async initialize BatchAgent system (register agents, start triggers)
    agent_os_service.init_batch_system().await;

    // mount existing axum HTTP/SSE routes (build_router) alongside gRPC, sharing runtime state
    let http_router = agent_os_service.build_http_router();
    let http_addr = std::net::SocketAddr::from(([0, 0, 0, 0], http_port));
    let mut servers = JoinSet::new();
    let http_shutdown = shutdown.clone();
    servers.spawn(async move {
        match tokio::net::TcpListener::bind(http_addr).await {
            Ok(listener) => {
                tracing::info!("Agent OS HTTP/SSE server starting on {}", http_addr);
                if let Err(e) = axum::serve(
                    listener,
                    axum::ServiceExt::<axum::extract::Request>::into_make_service(http_router),
                )
                .with_graceful_shutdown(http_shutdown.cancelled_owned())
                .await
                {
                    tracing::error!("HTTP server error: {}", e);
                    Err(e.to_string())
                } else {
                    Ok(())
                }
            }
            Err(e) => {
                tracing::error!("Failed to bind HTTP server on {}: {}", http_addr, e);
                eprintln!(
                    "Startup error: cannot bind HTTP on {http_addr}: {e}. \
                     Next step: stop the process using that port, or set AGENT_OS_HTTP_PORT to a free port."
                );
                Err(e.to_string())
            }
        }
    });

    tracing::info!("Agent OS gRPC server starting on {}", addr);

    let grpc_shutdown = shutdown.clone();
    servers.spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SeKernelServiceServer::with_interceptor(
                agent_os_service,
                jwt_interceptor,
            ))
            .serve_with_shutdown(addr, grpc_shutdown.cancelled_owned())
            .await
            .map_err(|error| {
                eprintln!(
                    "Startup error: cannot serve gRPC on {addr}: {error}. \
                     Next step: stop the other listener, or set AGENT_OS_API_GRPC_ADDR to a free address."
                );
                error.to_string()
            })
    });

    tokio::select! {
        _ = wait_for_shutdown_signal() => {}
        result = servers.join_next() => {
            tracing::error!(?result, "server exited before a shutdown signal");
        }
    }

    tracing::info!(
        timeout_secs = SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
        "starting graceful shutdown"
    );
    shutdown.cancel();
    if tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
        while let Some(result) = servers.join_next().await {
            if let Err(error) = result {
                tracing::warn!(?error, "server task failed during shutdown");
            }
        }
    })
    .await
    .is_err()
    {
        tracing::warn!("shutdown drain timed out; aborting remaining server tasks");
        servers.abort_all();
        while servers.join_next().await.is_some() {}
    }

    Ok(())
}
