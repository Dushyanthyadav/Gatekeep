//! Integration tests for `POST /v1/chat/completions` request validation (`400 Bad Request`).

mod common;

use std::error::Error;

use axum::{Router, extract::State, http::StatusCode};
use common::TestServer;
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::sync::mpsc;

async fn spawn_gateway_with_recording_upstream()
-> Result<(TestServer, TestServer, mpsc::UnboundedReceiver<()>), Box<dyn Error>> {
    let (hits_tx, hits_rx) = mpsc::unbounded_channel();
    let upstream_router = Router::new()
        .fallback(|State(tx): State<mpsc::UnboundedSender<()>>| async move {
            let _ = tx.send(());
            StatusCode::OK
        })
        .with_state(hits_tx);
    let upstream = TestServer::spawn(upstream_router).await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    Ok((upstream, gateway, hits_rx))
}

async fn assert_bad_request_json(response: reqwest::Response) -> Result<(), Box<dyn Error>> {
    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );

    let body: Value = response.json().await?;
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|msg| !msg.is_empty()),
        "expected non-empty error.message in 400 response body, got {body}"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_and_not_call_upstream_when_body_is_malformed_json()
-> Result<(), Box<dyn Error>> {
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(r#"{"model": "qwen-0.5b", "messages": ["#)
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "malformed JSON must be rejected before contacting upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_when_model_is_missing()
-> Result<(), Box<dyn Error>> {
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "messages": [
                { "role": "user", "content": "Say hello." }
            ]
        }))
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "request missing `model` must not contact upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_when_model_is_blank() -> Result<(), Box<dyn Error>>
{
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "   ",
            "messages": [
                { "role": "user", "content": "Say hello." }
            ]
        }))
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "request with blank `model` must not contact upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_when_messages_is_empty()
-> Result<(), Box<dyn Error>> {
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "qwen-0.5b",
            "messages": []
        }))
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "request with empty messages array must not contact upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_when_message_role_is_blank()
-> Result<(), Box<dyn Error>> {
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "qwen-0.5b",
            "messages": [
                { "role": "   ", "content": "Say hello." }
            ]
        }))
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "request with blank message `role` must not contact upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_when_message_content_is_not_string()
-> Result<(), Box<dyn Error>> {
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "qwen-0.5b",
            "messages": [
                { "role": "user", "content": 123 }
            ]
        }))
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "request with non-string message `content` must not contact upstream"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_should_return_400_when_stream_field_is_not_boolean()
-> Result<(), Box<dyn Error>> {
    let (_upstream, gateway, mut hits_rx) = spawn_gateway_with_recording_upstream().await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "qwen-0.5b",
            "messages": [
                { "role": "user", "content": "Say hello." }
            ],
            "stream": "yes"
        }))
        .send()
        .await?;

    assert_bad_request_json(response).await?;
    assert!(
        hits_rx.try_recv().is_err(),
        "request with non-boolean stream field must not contact upstream"
    );

    Ok(())
}
