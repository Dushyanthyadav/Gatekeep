//! Binary entrypoint for the `gatekeep` HTTP inference gateway.

use std::{
    io::{self, Write},
    process::ExitCode,
};

use gatekeep::{GatewayConfig, build_router};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> ExitCode {
    let config = match GatewayConfig::from_env() {
        Ok(config) => config,
        Err(err) => {
            eprintln!("configuration error: {err}");
            return ExitCode::from(1);
        }
    };

    let listener = match TcpListener::bind(config.listen_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("failed to bind {}: {err}", config.listen_addr);
            return ExitCode::from(1);
        }
    };

    let local_addr = match listener.local_addr() {
        Ok(addr) => addr,
        Err(err) => {
            eprintln!("failed to read bound local address: {err}");
            return ExitCode::from(1);
        }
    };

    println!("gatekeep listening on http://{local_addr}");
    let _ = io::stdout().flush();

    let router = build_router(config);
    if let Err(err) = axum::serve(listener, router).await {
        eprintln!("gateway server error: {err}");
        return ExitCode::from(1);
    }

    ExitCode::SUCCESS
}
