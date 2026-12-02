//! Shared integration test server harness bound to an ephemeral loopback port.

use std::error::Error;

use axum::Router;
use tokio::{net::TcpListener, task::JoinHandle};

/// Ephemeral local HTTP server that aborts its background task on drop.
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
