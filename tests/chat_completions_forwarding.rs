//! Integration tests for non-streaming `POST /v1/chat/completions` forwarding.

mod common;

use std::error::Error;

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri, header},
};
use common::TestServer;
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::sync::mpsc::{self, UnboundedSender};

#[derive(Debug)]
struct CapturedUpstreamRequest {
    method: Method,
    path: String,
    content_type: Option<String>,
    body: Bytes,
}

#[derive(Clone)]
struct MockUpstreamState {
    captured_tx: UnboundedSender<CapturedUpstreamRequest>,
    response_body: Bytes,
}

async fn record_and_respond(
    State(state): State<MockUpstreamState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], Bytes) {
    let path = uri
        .path_and_query()
        .map_or_else(|| uri.path().to_owned(), ToString::to_string);
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    let _ = state.captured_tx.send(CapturedUpstreamRequest {
        method,
        path,
        content_type,
        body,
    });

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        state.response_body,
    )
}

#[tokio::test]
async fn post_chat_completions_should_forward_request_to_upstream_and_return_upstream_response()
-> Result<(), Box<dyn Error>> {
    let expected_upstream_response = json!({
        "id": "chatcmpl-test-001",
        "object": "chat.completion",
        "created": 1_700_000_000,
        "model": "qwen-0.5b",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "Hello from local test upstream!"
                },
                "finish_reason": "stop"
            }
        ],
        "usage": {
            "prompt_tokens": 12,
            "completion_tokens": 6,
            "total_tokens": 18
        }
    });

    let (captured_tx, mut captured_rx) = mpsc::unbounded_channel();
    let upstream_state = MockUpstreamState {
        captured_tx,
        response_body: Bytes::from(serde_json::to_vec(&expected_upstream_response)?),
    };
    let upstream_router = Router::new()
        .fallback(record_and_respond)
        .with_state(upstream_state);
    let upstream_server = TestServer::spawn(upstream_router).await?;

    let gateway_router = build_router(GatewayConfig::new(upstream_server.base_url.clone()));
    let gateway_server = TestServer::spawn(gateway_router).await?;

    let request_payload = json!({
        "model": "qwen-0.5b",
        "messages": [
            { "role": "system", "content": "You are concise." },
            { "role": "user", "content": "Say hello." }
        ],
        "stream": false
    });

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway_server.base_url))
        .json(&request_payload)
        .send()
        .await?;

    let response_status = response.status();
    let response_content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let response_bytes = response.bytes().await?;

    let forwarded = captured_rx.try_recv().unwrap_or_else(|_| {
        panic!(
            "expected gateway to forward POST /v1/chat/completions to upstream, \
             but upstream received no request (gateway returned {response_status} with body {:?})",
            String::from_utf8_lossy(&response_bytes)
        )
    });

    assert_eq!(forwarded.method, Method::POST);
    assert_eq!(forwarded.path, "/v1/chat/completions");
    assert_eq!(forwarded.content_type.as_deref(), Some("application/json"));
    let forwarded_json: Value = serde_json::from_slice(&forwarded.body)?;
    assert_eq!(forwarded_json, request_payload);

    assert_eq!(response_status, reqwest::StatusCode::OK);
    assert_eq!(response_content_type.as_deref(), Some("application/json"));
    let response_json: Value = serde_json::from_slice(&response_bytes)?;
    assert_eq!(response_json, expected_upstream_response);

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_default_to_buffered_and_preserve_extra_fields_when_stream_omitted()
-> Result<(), Box<dyn Error>> {
    let expected_upstream_response = json!({
        "id": "chatcmpl-test-002",
        "object": "chat.completion",
        "choices": []
    });

    let (captured_tx, mut captured_rx) = mpsc::unbounded_channel();
    let upstream_state = MockUpstreamState {
        captured_tx,
        response_body: Bytes::from(serde_json::to_vec(&expected_upstream_response)?),
    };
    let upstream_server = TestServer::spawn(
        Router::new()
            .fallback(record_and_respond)
            .with_state(upstream_state),
    )
    .await?;
    let gateway_server = TestServer::spawn(build_router(GatewayConfig::new(
        upstream_server.base_url.clone(),
    )))
    .await?;

    let request_payload = json!({
        "model": "qwen-0.5b",
        "messages": [{ "role": "user", "content": "Hello" }],
        "temperature": 0.25,
        "max_tokens": 64
    });

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway_server.base_url))
        .json(&request_payload)
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let response_json: Value = response.json().await?;
    assert_eq!(response_json, expected_upstream_response);

    let forwarded = captured_rx
        .try_recv()
        .expect("upstream should receive forwarded request");
    let forwarded_json: Value = serde_json::from_slice(&forwarded.body)?;
    assert_eq!(forwarded_json, request_payload);

    Ok(())
}
