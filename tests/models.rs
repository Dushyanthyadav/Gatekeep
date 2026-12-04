//! Integration tests for `GET /v1/models` model-discovery forwarding.

mod common;

use std::{error::Error, future::pending, time::Duration};

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{Method, StatusCode, Uri, header},
};
use common::{TestServer, closed_local_base_url};
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::sync::mpsc::{self, UnboundedSender};

#[derive(Debug)]
struct CapturedUpstreamRequest {
    method: Method,
    path: String,
}

#[derive(Clone)]
struct MockModelsUpstream {
    captured_tx: UnboundedSender<CapturedUpstreamRequest>,
    response_body: Bytes,
}

async fn record_and_return_models(
    State(state): State<MockModelsUpstream>,
    method: Method,
    uri: Uri,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], Bytes) {
    let path = uri
        .path_and_query()
        .map_or_else(|| uri.path().to_owned(), ToString::to_string);
    let _ = state
        .captured_tx
        .send(CapturedUpstreamRequest { method, path });

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        state.response_body,
    )
}

#[tokio::test]
async fn get_models_should_forward_request_to_upstream_and_return_model_list()
-> Result<(), Box<dyn Error>> {
    let expected_models_response = json!({
        "object": "list",
        "data": [
            {
                "id": "qwen-0.5b",
                "object": "model",
                "created": 1_700_000_000,
                "owned_by": "vllm"
            }
        ]
    });

    let (captured_tx, mut captured_rx) = mpsc::unbounded_channel();
    let upstream_state = MockModelsUpstream {
        captured_tx,
        response_body: Bytes::from(serde_json::to_vec(&expected_models_response)?),
    };
    let upstream = TestServer::spawn(
        Router::new()
            .fallback(record_and_return_models)
            .with_state(upstream_state),
    )
    .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/v1/models", gateway.base_url))
        .send()
        .await?;

    let status = response.status();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let response_bytes = response.bytes().await?;

    let forwarded = captured_rx.try_recv().unwrap_or_else(|_| {
        panic!(
            "expected gateway to forward GET /v1/models to upstream, \
             but upstream received no request (gateway returned {status})"
        )
    });
    assert_eq!(forwarded.method, Method::GET);
    assert_eq!(forwarded.path, "/v1/models");

    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(content_type.as_deref(), Some("application/json"));
    let body: Value = serde_json::from_slice(&response_bytes)?;
    assert_eq!(body, expected_models_response);

    Ok(())
}

#[tokio::test]
async fn get_models_should_return_502_json_error_when_upstream_is_unreachable()
-> Result<(), Box<dyn Error>> {
    let unreachable_upstream = closed_local_base_url().await?;
    let gateway = TestServer::spawn(build_router(GatewayConfig::new(unreachable_upstream))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/v1/models", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::BAD_GATEWAY);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body: Value = response.json().await?;
    assert_eq!(body["error"]["type"], "bad_gateway");
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|msg| !msg.is_empty()),
        "expected non-empty error.message in 502 response, got {body}"
    );

    Ok(())
}

#[tokio::test]
async fn get_models_should_return_504_json_error_when_upstream_exceeds_timeout()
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
        client.get(format!("{}/v1/models", gateway.base_url)).send(),
    )
    .await
    .expect("GET /v1/models did not enforce upstream_timeout")?;

    assert_eq!(response.status(), reqwest::StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body: Value = response.json().await?;
    assert_eq!(body["error"]["type"], "gateway_timeout");

    Ok(())
}

#[tokio::test]
async fn get_models_should_pass_through_valid_upstream_http_error_response()
-> Result<(), Box<dyn Error>> {
    let upstream_error = json!({
        "error": {
            "message": "model registry temporarily unavailable",
            "type": "server_error"
        }
    });
    let serialized = serde_json::to_string(&upstream_error)?;

    let upstream = TestServer::spawn(Router::new().fallback(move || {
        let body = serialized.clone();
        async move {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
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
        .get(format!("{}/v1/models", gateway.base_url))
        .send()
        .await?;

    assert_eq!(
        response.status(),
        reqwest::StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let actual: Value = response.json().await?;
    assert_eq!(actual, upstream_error);

    Ok(())
}

#[tokio::test]
async fn post_models_should_return_method_not_allowed() -> Result<(), Box<dyn Error>> {
    let unreachable_upstream = closed_local_base_url().await?;
    let gateway = TestServer::spawn(build_router(GatewayConfig::new(unreachable_upstream))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/models", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    Ok(())
}
