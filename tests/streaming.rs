//! Integration tests for incremental SSE streaming (`"stream": true`) on `POST /v1/chat/completions`.

mod common;

use std::{error::Error, future::pending, sync::Arc, time::Duration};

use axum::{
    Router,
    http::{StatusCode, header},
};
use common::{RawTcpServer, TestServer};
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Notify, oneshot},
};

async fn read_http_request(socket: &mut TcpStream) -> std::io::Result<(String, Vec<u8>)> {
    let mut buffer = Vec::with_capacity(1024);
    let mut scratch = [0_u8; 512];

    let header_end = loop {
        let n = socket.read(&mut scratch).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed before HTTP headers completed",
            ));
        }
        buffer.extend_from_slice(&scratch[..n]);
        if let Some(pos) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let header_str = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let request_line = header_str.lines().next().unwrap_or_default().to_owned();
    let content_length = header_str
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);

    while buffer.len() < header_end + content_length {
        let n = socket.read(&mut scratch).await?;
        if n == 0 {
            break;
        }
        buffer.extend_from_slice(&scratch[..n]);
    }

    let body = buffer[header_end..header_end + content_length].to_vec();
    Ok((request_line, body))
}

async fn write_sse_headers(socket: &mut TcpStream) -> std::io::Result<()> {
    socket
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
        )
        .await?;
    socket.flush().await
}

async fn write_chunk(socket: &mut TcpStream, data: &str) -> std::io::Result<()> {
    let header = format!("{:X}\r\n", data.len());
    socket.write_all(header.as_bytes()).await?;
    socket.write_all(data.as_bytes()).await?;
    socket.write_all(b"\r\n").await?;
    socket.flush().await
}

#[tokio::test]
async fn post_chat_completions_with_stream_true_should_relay_sse_chunks_before_upstream_finishes()
-> Result<(), Box<dyn Error>> {
    let chunk_1 = "data: {\"id\":\"chatcmpl-stream-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello\"}}]}\n\n";
    let chunk_2 = "data: {\"id\":\"chatcmpl-stream-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\" world!\"}}]}\n\n";
    let chunk_3 = "data: [DONE]\n\n";

    let release_remaining = Arc::new(Notify::new());
    let (captured_tx, captured_rx) = oneshot::channel::<(String, Vec<u8>)>();

    let release_clone = Arc::clone(&release_remaining);
    let upstream = RawTcpServer::spawn(move |mut socket| async move {
        let Ok(captured) = read_http_request(&mut socket).await else {
            return;
        };
        let _ = captured_tx.send(captured);

        if write_sse_headers(&mut socket).await.is_err() {
            return;
        }
        if write_chunk(&mut socket, chunk_1).await.is_err() {
            return;
        }

        release_clone.notified().await;
        let _ = write_chunk(&mut socket, chunk_2).await;
        let _ = write_chunk(&mut socket, chunk_3).await;
        let _ = socket.write_all(b"0\r\n\r\n").await;
        let _ = socket.flush().await;
    })
    .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let request_payload = json!({
        "model": "qwen-0.5b",
        "messages": [
            { "role": "user", "content": "Stream a greeting." }
        ],
        "stream": true
    });

    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut response = tokio::time::timeout(
        Duration::from_millis(250),
        client
            .post(format!("{}/v1/chat/completions", gateway.base_url))
            .json(&request_payload)
            .send(),
    )
    .await
    .expect(
        "gateway buffered response instead of returning headers before upstream stream finished",
    )?;

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    assert!(
        content_type.starts_with("text/event-stream"),
        "expected text/event-stream content-type, got {content_type:?}"
    );

    // Prove incremental relay: read chunk_1 while upstream is still waiting on `release_remaining`.
    let first_chunk = tokio::time::timeout(Duration::from_millis(250), response.chunk())
        .await
        .expect("gateway did not deliver first SSE chunk before upstream finished")?
        .expect("expected first SSE chunk before stream EOF");
    assert_eq!(std::str::from_utf8(&first_chunk)?, chunk_1);

    let (request_line, raw_body) = tokio::time::timeout(Duration::from_millis(250), captured_rx)
        .await
        .expect("upstream should have received forwarded streaming request")?;
    assert_eq!(request_line, "POST /v1/chat/completions HTTP/1.1");
    let forwarded_json: Value = serde_json::from_slice(&raw_body)?;
    assert_eq!(forwarded_json, request_payload);

    // Only after the client received chunk_1 do we release chunk_2 + [DONE] and finish the stream.
    release_remaining.notify_one();

    let mut remaining = Vec::new();
    while let Some(chunk) = tokio::time::timeout(Duration::from_millis(250), response.chunk())
        .await
        .expect("timed out reading remaining SSE chunks")?
    {
        remaining.extend_from_slice(&chunk);
    }

    assert_eq!(
        std::str::from_utf8(&remaining)?,
        format!("{chunk_2}{chunk_3}")
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_with_stream_true_should_cancel_upstream_when_client_disconnects()
-> Result<(), Box<dyn Error>> {
    let first_sse = "data: {\"id\":\"chatcmpl-cancel\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n";
    let client_dropped = Arc::new(Notify::new());
    let (upstream_cancelled_tx, upstream_cancelled_rx) = oneshot::channel::<()>();

    let notify_clone = Arc::clone(&client_dropped);
    let upstream = RawTcpServer::spawn(move |mut socket| async move {
        if read_http_request(&mut socket).await.is_err() {
            return;
        }
        if write_sse_headers(&mut socket).await.is_err() {
            return;
        }
        if write_chunk(&mut socket, first_sse).await.is_err() {
            return;
        }

        notify_clone.notified().await;
        loop {
            if write_chunk(&mut socket, "data: {\"keepalive\":true}\n\n")
                .await
                .is_err()
            {
                let _ = upstream_cancelled_tx.send(());
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut response = tokio::time::timeout(
        Duration::from_millis(250),
        client
            .post(format!("{}/v1/chat/completions", gateway.base_url))
            .json(&json!({
                "model": "qwen-0.5b",
                "messages": [{ "role": "user", "content": "Long stream" }],
                "stream": true
            }))
            .send(),
    )
    .await
    .expect("gateway buffered streaming response instead of starting SSE stream")?;

    let chunk = tokio::time::timeout(Duration::from_millis(250), response.chunk())
        .await
        .expect("timed out waiting for initial SSE chunk")?
        .expect("expected initial SSE chunk");
    assert_eq!(std::str::from_utf8(&chunk)?, first_sse);

    // Disconnect downstream client mid-stream and verify upstream socket closes.
    drop(response);
    drop(client);
    client_dropped.notify_one();

    tokio::time::timeout(Duration::from_millis(500), upstream_cancelled_rx)
        .await
        .expect("expected gateway to close upstream stream after client disconnected")?;

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_with_stream_true_should_return_504_when_upstream_headers_stall()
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
            .json(&json!({
                "model": "qwen-0.5b",
                "messages": [{ "role": "user", "content": "Hi" }],
                "stream": true
            }))
            .send(),
    )
    .await
    .expect("gateway did not time out stalled streaming headers")?;

    assert_eq!(response.status(), reqwest::StatusCode::GATEWAY_TIMEOUT);
    let body: Value = response.json().await?;
    assert_eq!(body["error"]["type"], "gateway_timeout");

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_with_stream_true_should_abort_stream_when_upstream_chunk_stalls()
-> Result<(), Box<dyn Error>> {
    let first_sse = "data: {\"id\":\"chatcmpl-stall\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n";
    let upstream = RawTcpServer::spawn(move |mut socket| async move {
        if read_http_request(&mut socket).await.is_err() {
            return;
        }
        if write_sse_headers(&mut socket).await.is_err() {
            return;
        }
        if write_chunk(&mut socket, first_sse).await.is_err() {
            return;
        }
        // Stall indefinitely before sending `[DONE]` or closing chunked encoding.
        pending::<()>().await;
    })
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        upstream_timeout: Duration::from_millis(40),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut response = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&json!({
            "model": "qwen-0.5b",
            "messages": [{ "role": "user", "content": "Hi" }],
            "stream": true
        }))
        .send()
        .await?;

    let chunk = response
        .chunk()
        .await?
        .expect("expected initial SSE chunk before stall");
    assert_eq!(std::str::from_utf8(&chunk)?, first_sse);

    let stalled_read = tokio::time::timeout(Duration::from_millis(250), response.chunk())
        .await
        .expect("gateway did not abort stalled SSE stream within 250ms");
    assert!(
        stalled_read.is_err(),
        "expected stream error when upstream stalled mid-SSE without sending final chunk, got {stalled_read:?}"
    );

    Ok(())
}

#[tokio::test]
async fn post_chat_completions_with_stream_true_should_pass_through_upstream_http_error()
-> Result<(), Box<dyn Error>> {
    let error_json = json!({
        "error": {
            "message": "model `missing` not loaded",
            "type": "invalid_request_error"
        }
    });
    let serialized = serde_json::to_string(&error_json)?;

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
            "model": "missing",
            "messages": [{ "role": "user", "content": "Hi" }],
            "stream": true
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
    let actual: Value = response.json().await?;
    assert_eq!(actual, error_json);

    Ok(())
}
