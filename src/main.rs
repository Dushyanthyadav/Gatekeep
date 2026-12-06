//! Binary entrypoint for the `gatekeep` HTTP inference gateway.
//!
//! Loads configuration from `GATEKEEP_*` environment variables, binds the
//! listener, and serves until the process is stopped.

use std::{
    io::{self, Write},
    process::ExitCode,
};

use gatekeep::{GatewayConfig, build_router};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("gatekeep: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    tracing_subscriber::fmt()
        .json()
        .with_current_span(false)
        .with_span_list(false)
        .with_max_level(tracing::Level::INFO)
        .init();

    let config = GatewayConfig::from_env().map_err(|err| format!("configuration error: {err}"))?;

    let listener = TcpListener::bind(config.listen_addr)
        .await
        .map_err(|err| format!("failed to bind {}: {err}", config.listen_addr))?;
    let local_addr = listener
        .local_addr()
        .map_err(|err| format!("failed to read bound address: {err}"))?;

    // Tests and scripts read this line to find the bound port (e.g. when using port 0).
    println!("gatekeep listening on http://{local_addr}");
    let _ = io::stdout().flush();

    axum::serve(listener, build_router(config))
        .await
        .map_err(|err| format!("server error: {err}"))
}
