//! Shared helpers for integration tests: local servers bound to ephemeral loopback ports.
//!
//! Each `tests/*.rs` file compiles this module separately and uses only some of the
//! helpers, so unused-item warnings are expected here.
#![allow(dead_code)]

use std::error::Error;

use axum::Router;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

/// An Axum app served on `127.0.0.1:<ephemeral port>`. Stops when dropped.
pub struct TestServer {
    /// Base URL (`http://127.0.0.1:<port>`) for sending HTTP requests to this server.
    pub base_url: String,
    handle: JoinHandle<()>,
}

impl TestServer {
    /// Binds to `127.0.0.1:0` and serves `router` in a background Tokio task.
    pub async fn spawn(router: Router) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let local_addr = listener.local_addr()?;
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Ok(Self {
            base_url: format!("http://{local_addr}"),
            handle,
        })
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// A raw TCP server that accepts a single connection and hands the socket to `handler`.
///
/// Useful for upstream behaviors an HTTP framework won't produce, such as invalid HTTP,
/// stalling mid-body, or hand-written chunked SSE. Stops when dropped.
pub struct RawTcpServer {
    /// Base URL (`http://127.0.0.1:<port>`) for this server.
    pub base_url: String,
    handle: JoinHandle<()>,
}

impl RawTcpServer {
    /// Binds to `127.0.0.1:0` and runs `handler` on the first accepted connection.
    pub async fn spawn<F, Fut>(handler: F) -> Result<Self, Box<dyn Error>>
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let local_addr = listener.local_addr()?;
        let handle = tokio::spawn(async move {
            if let Ok((socket, _)) = listener.accept().await {
                handler(socket).await;
            }
        });

        Ok(Self {
            base_url: format!("http://{local_addr}"),
            handle,
        })
    }
}

impl Drop for RawTcpServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Returns an `http://127.0.0.1:<port>` URL where nothing is listening, so connections are refused.
pub async fn closed_local_base_url() -> Result<String, Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    drop(listener);
    Ok(format!("http://{addr}"))
}
