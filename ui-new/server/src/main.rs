use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tracing_subscriber::EnvFilter;
use uc_ui_bridge::{app, AppState, Config, UPSTREAM_TIMEOUT};

#[tokio::main]
async fn main() {
    match std::env::args().nth(1).as_deref() {
        None => serve().await,
        Some("healthcheck") => std::process::exit(healthcheck().await),
        Some(other) => {
            eprintln!(
                "unknown command {other:?}: run with no arguments to serve, or with healthcheck"
            );
            std::process::exit(2);
        }
    }
}

async fn serve() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env().unwrap_or_else(|error| {
        tracing::error!("invalid server configuration: {error}");
        std::process::exit(1);
    });
    let addr: SocketAddr = ([0, 0, 0, 0], config.port).into();

    tracing::info!(
        uc_server = %config.uc_server,
        auth_enabled = config.auth_enabled,
        web_dist = ?config.web_dist,
        "Unity Catalog UI bridge listening on {addr}"
    );

    let state = AppState {
        http: reqwest::Client::builder()
            .timeout(UPSTREAM_TIMEOUT)
            .build()
            .expect("failed to build HTTP client"),
        config: Arc::new(config),
        upstream_timeout: UPSTREAM_TIMEOUT,
    };

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

/// Exits 0 when the bridge on `PORT` answers `/healthz`, for the image's
/// health check: the runtime image has no shell or curl.
async fn healthcheck() -> i32 {
    let port = match Config::port_from_env() {
        Ok(port) => port,
        Err(error) => {
            eprintln!("{error}");
            return 1;
        }
    };
    let url = format!("http://127.0.0.1:{port}/healthz");
    // A proxy from the container's environment would never reach this loopback
    // address.
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .expect("failed to build HTTP client");
    let response = client.get(&url).send().await;
    match response {
        Ok(response) if response.status().is_success() => 0,
        Ok(response) => {
            eprintln!("{url} answered {}", response.status());
            1
        }
        Err(error) => {
            eprintln!("{url} failed: {error}");
            1
        }
    }
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
}
