//! Integration tests for the gateway-owned `GET /health` liveness endpoint.

mod common;

use std::error::Error;

use axum::{
    Router,
    extract::State,
    http::{StatusCode, Uri},
};
use common::TestServer;
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

async fn closed_local_base_url() -> Result<String, Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    drop(listener);
    Ok(format!("http://{addr}"))
}

#[tokio::test]
async fn get_health_should_return_ok_json_even_when_upstream_is_unreachable()
-> Result<(), Box<dyn Error>> {
    let unreachable_upstream = closed_local_base_url().await?;
    let gateway = TestServer::spawn(build_router(GatewayConfig::new(unreachable_upstream))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/health", gateway.base_url))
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
    assert_eq!(body, json!({ "status": "ok" }));

    Ok(())
}

#[tokio::test]
async fn get_health_should_be_served_locally_without_calling_upstream() -> Result<(), Box<dyn Error>>
{
    let (upstream_hits_tx, mut upstream_hits_rx) = mpsc::unbounded_channel::<String>();
    let upstream_router = Router::new()
        .fallback(
            |State(tx): State<mpsc::UnboundedSender<String>>, uri: Uri| async move {
                let _ = tx.send(uri.path().to_owned());
                StatusCode::INTERNAL_SERVER_ERROR
            },
        )
        .with_state(upstream_hits_tx);
    let upstream = TestServer::spawn(upstream_router).await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/health", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert!(
        upstream_hits_rx.try_recv().is_err(),
        "GET /health belongs to the gateway and must not hit the upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_health_should_return_method_not_allowed() -> Result<(), Box<dyn Error>> {
    let unreachable_upstream = closed_local_base_url().await?;
    let gateway = TestServer::spawn(build_router(GatewayConfig::new(unreachable_upstream))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/health", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    Ok(())
}
