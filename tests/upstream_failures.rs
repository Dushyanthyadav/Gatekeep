//! Integration tests for upstream timeouts (`504`), connection/protocol failures (`502`),
//! and valid upstream HTTP error passthrough.

mod common;

use std::{error::Error, future::pending, time::Duration};

use axum::{
    Router,
    http::{StatusCode, header},
};
use common::TestServer;
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

struct RawTcpUpstream {
    base_url: String,
    handle: JoinHandle<()>,
}

impl Drop for RawTcpUpstream {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn valid_chat_request() -> Value {
    json!({
        "model": "qwen-0.5b",
        "messages": [
            { "role": "user", "content": "Say hello." }
        ]
    })
}

async fn assert_gateway_json_error(
    response: reqwest::Response,
    expected_status: reqwest::StatusCode,
) -> Result<(), Box<dyn Error>> {
    assert_eq!(response.status(), expected_status);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );

    let body: Value = response.json().await?;
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|msg| !msg.is_empty()),
        "expected non-empty error.message in {expected_status} response, got {body}"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_504_json_error_when_upstream_exceeds_timeout()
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
        client
            .post(format!("{}/v1/chat/completions", gateway.base_url))
            .json(&valid_chat_request())
            .send(),
    )
    .await
    .expect("gateway did not enforce upstream_timeout within 250ms")?;

    assert_gateway_json_error(response, reqwest::StatusCode::GATEWAY_TIMEOUT).await
}

#[tokio::test]
async fn post_chat_completions_should_return_504_json_error_when_upstream_stalls_mid_body()
-> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let handle = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 128\r\n\r\n{",
                )
                .await;
            pending::<()>().await;
        }
    });
    let stalled_body_upstream = RawTcpUpstream {
        base_url: format!("http://{addr}"),
        handle,
    };

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        upstream_timeout: Duration::from_millis(40),
        ..GatewayConfig::new(stalled_body_upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = tokio::time::timeout(
        Duration::from_millis(250),
        client
            .post(format!("{}/v1/chat/completions", gateway.base_url))
            .json(&valid_chat_request())
            .send(),
    )
    .await
    .expect("gateway did not time out stalled upstream response body within 250ms")?;

    assert_gateway_json_error(response, reqwest::StatusCode::GATEWAY_TIMEOUT).await
}

#[tokio::test]
async fn post_chat_completions_should_return_502_json_error_when_upstream_connection_fails()
-> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let closed_addr = listener.local_addr()?;
    drop(listener);

    let gateway = TestServer::spawn(build_router(GatewayConfig::new(format!(
        "http://{closed_addr}"
    ))))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&valid_chat_request())
        .send()
        .await?;

    assert_gateway_json_error(response, reqwest::StatusCode::BAD_GATEWAY).await
}

#[tokio::test]
async fn post_chat_completions_should_return_502_json_error_when_upstream_returns_malformed_http()
-> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let handle = tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0_u8; 1024];
            let _ = socket.read(&mut buf).await;
            let _ = socket.write_all(b"NOT_VALID_HTTP\r\n\r\n").await;
        }
    });
    let broken_upstream = RawTcpUpstream {
        base_url: format!("http://{addr}"),
        handle,
    };

    let gateway = TestServer::spawn(build_router(GatewayConfig::new(
        broken_upstream.base_url.clone(),
    )))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&valid_chat_request())
        .send()
        .await?;

    assert_gateway_json_error(response, reqwest::StatusCode::BAD_GATEWAY).await
}

#[tokio::test]
async fn post_chat_completions_should_pass_through_valid_upstream_http_error_status_and_body()
-> Result<(), Box<dyn Error>> {
    let upstream_error_body = json!({
        "error": {
            "message": "The model `unknown-model` does not exist.",
            "type": "invalid_request_error",
            "code": "model_not_found"
        }
    });
    let serialized = serde_json::to_string(&upstream_error_body)?;

    let upstream = TestServer::spawn(Router::new().fallback(move || {
        let body = serialized.clone();
        async move {
            (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                body,
            )
        }
    }))
    .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "unknown-model",
            "messages": [{ "role": "user", "content": "Hello" }]
        }))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let actual_body: Value = response.json().await?;
    assert_eq!(actual_body, upstream_error_body);

    Ok(())
}
