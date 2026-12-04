//! Integration tests for the gateway-owned `GET /ready` readiness endpoint.

mod common;

use std::{error::Error, future::pending, time::Duration};

use axum::{
    Router,
    extract::State,
    http::{Method, StatusCode, Uri},
};
use common::{TestServer, closed_local_base_url};
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::sync::mpsc;

#[tokio::test]
async fn get_ready_should_return_200_when_config_is_valid_and_upstream_probe_succeeds()
-> Result<(), Box<dyn Error>> {
    let (probe_tx, mut probe_rx) = mpsc::unbounded_channel::<(Method, String)>();
    let upstream_router = Router::new()
        .fallback(
            |State(tx): State<mpsc::UnboundedSender<(Method, String)>>,
             method: Method,
             uri: Uri| async move {
                let _ = tx.send((method, uri.path().to_owned()));
                StatusCode::OK
            },
        )
        .with_state(probe_tx);
    let upstream = TestServer::spawn(upstream_router).await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/ready", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body: Value = response.json().await?;
    assert_eq!(body, json!({ "status": "ready" }));

    let (probed_method, probed_path) = probe_rx
        .try_recv()
        .expect("expected GET /ready to probe the configured upstream");
    assert_eq!(probed_method, Method::GET);
    assert_eq!(probed_path, "/health");

    Ok(())
}

#[tokio::test]
async fn get_ready_should_return_503_when_upstream_is_unreachable() -> Result<(), Box<dyn Error>> {
    let unreachable_upstream = closed_local_base_url().await?;
    let gateway = TestServer::spawn(build_router(GatewayConfig::new(unreachable_upstream))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/ready", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body: Value = response.json().await?;
    assert_eq!(body["status"], "not_ready");

    Ok(())
}

#[tokio::test]
async fn get_ready_should_return_503_when_upstream_probe_returns_error_status()
-> Result<(), Box<dyn Error>> {
    let upstream_router = Router::new().fallback(|| async { StatusCode::SERVICE_UNAVAILABLE });
    let upstream = TestServer::spawn(upstream_router).await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/ready", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body: Value = response.json().await?;
    assert_eq!(body["status"], "not_ready");

    Ok(())
}

#[tokio::test]
async fn get_ready_should_return_503_when_upstream_probe_exceeds_timeout()
-> Result<(), Box<dyn Error>> {
    let stalled_upstream = TestServer::spawn(Router::new().fallback(pending::<StatusCode>)).await?;
    let gateway = TestServer::spawn(build_router(GatewayConfig {
        upstream_timeout: Duration::from_millis(40),
        ..GatewayConfig::new(stalled_upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = tokio::time::timeout(
        Duration::from_millis(250),
        client.get(format!("{}/ready", gateway.base_url)).send(),
    )
    .await
    .expect("GET /ready did not enforce upstream_timeout")?;

    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = response.json().await?;
    assert_eq!(body["status"], "not_ready");

    Ok(())
}

#[tokio::test]
async fn get_ready_should_return_503_when_upstream_url_config_is_invalid()
-> Result<(), Box<dyn Error>> {
    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new("not-a-valid-http-url"))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/ready", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body: Value = response.json().await?;
    assert_eq!(body["status"], "not_ready");

    Ok(())
}
