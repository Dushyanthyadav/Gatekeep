//! Integration tests for observability: Prometheus `GET /metrics`, `x-request-id`
//! propagation/generation, and structured `tracing` logs without prompt/response leakage.

mod common;

use std::{
    error::Error,
    future::pending,
    io::{BufRead, BufReader, Read},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
};
use common::{RawTcpServer, TestServer};
use gatekeep::{GatewayConfig, build_router};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{Notify, mpsc},
};

fn valid_chat_payload(stream: bool) -> serde_json::Value {
    json!({
        "model": "qwen-0.5b",
        "messages": [{ "role": "user", "content": "Hello" }],
        "stream": stream
    })
}

/// Parses a single scalar metric line (`<metric_name> <number>`) from Prometheus text output.
fn parse_metric_value(metrics_body: &str, metric_name: &str) -> Option<f64> {
    metrics_body.lines().find_map(|line| {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return None;
        }
        let (name, raw_val) = trimmed.split_once(' ')?;
        (name == metric_name)
            .then(|| raw_val.trim().parse::<f64>().ok())
            .flatten()
    })
}

#[tokio::test]
async fn get_metrics_should_return_prometheus_format_locally_without_calling_upstream()
-> Result<(), Box<dyn Error>> {
    let (hits_tx, mut hits_rx) = mpsc::unbounded_channel::<()>();
    let upstream = TestServer::spawn(
        Router::new()
            .fallback(|State(tx): State<mpsc::UnboundedSender<()>>| async move {
                let _ = tx.send(());
                StatusCode::INTERNAL_SERVER_ERROR
            })
            .with_state(hits_tx),
    )
    .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .get(format!("{}/metrics", gateway.base_url))
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    assert!(
        content_type.starts_with("text/plain; version=0.0.4"),
        "expected Prometheus text content-type, got {content_type:?}"
    );

    let body = response.text().await?;
    assert!(body.contains("# TYPE gatekeep_requests_total counter"));
    assert!(body.contains("# TYPE gatekeep_requests_completed_total counter"));
    assert!(body.contains("# TYPE gatekeep_requests_rejected_total counter"));
    assert!(body.contains("# TYPE gatekeep_requests_timed_out_total counter"));
    assert!(body.contains("# TYPE gatekeep_active_requests gauge"));
    assert!(body.contains("# TYPE gatekeep_request_duration_seconds histogram"));
    assert!(
        hits_rx.try_recv().is_err(),
        "GET /metrics belongs to the gateway and must never hit upstream"
    );

    let post_resp = client
        .post(format!("{}/metrics", gateway.base_url))
        .send()
        .await?;
    assert_eq!(post_resp.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    Ok(())
}

#[tokio::test]
async fn metrics_should_count_completed_rejected_and_timed_out_requests_and_record_duration()
-> Result<(), Box<dyn Error>> {
    let stall_next = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stall_flag = Arc::clone(&stall_next);

    let upstream = TestServer::spawn(Router::new().fallback(move || {
        let should_stall = stall_flag.load(std::sync::atomic::Ordering::SeqCst);
        async move {
            if should_stall {
                pending::<()>().await;
            }
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"id":"1","object":"chat.completion","choices":[]}"#,
            )
        }
    }))
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        upstream_timeout: Duration::from_millis(40),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let chat_url = format!("{}/v1/chat/completions", gateway.base_url);

    // 1. Valid request -> completed (200 OK).
    let ok_resp = client
        .post(&chat_url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_eq!(ok_resp.status(), reqwest::StatusCode::OK);

    // 2. Malformed JSON -> rejected (400 Bad Request).
    let bad_resp = client
        .post(&chat_url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body("{invalid")
        .send()
        .await?;
    assert_eq!(bad_resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // 3. Stalled upstream -> timed out (504 Gateway Timeout).
    stall_next.store(true, std::sync::atomic::Ordering::SeqCst);
    let timeout_resp = client
        .post(&chat_url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_eq!(timeout_resp.status(), reqwest::StatusCode::GATEWAY_TIMEOUT);

    let metrics_text = client
        .get(format!("{}/metrics", gateway.base_url))
        .send()
        .await?
        .text()
        .await?;

    assert_eq!(
        parse_metric_value(&metrics_text, "gatekeep_requests_total"),
        Some(3.0),
        "metrics:\n{metrics_text}"
    );
    assert_eq!(
        parse_metric_value(&metrics_text, "gatekeep_requests_completed_total"),
        Some(1.0),
        "metrics:\n{metrics_text}"
    );
    assert_eq!(
        parse_metric_value(&metrics_text, "gatekeep_requests_rejected_total"),
        Some(1.0),
        "metrics:\n{metrics_text}"
    );
    assert_eq!(
        parse_metric_value(&metrics_text, "gatekeep_requests_timed_out_total"),
        Some(1.0),
        "metrics:\n{metrics_text}"
    );
    assert_eq!(
        parse_metric_value(&metrics_text, "gatekeep_active_requests"),
        Some(0.0),
        "metrics:\n{metrics_text}"
    );
    assert_eq!(
        parse_metric_value(&metrics_text, "gatekeep_request_duration_seconds_count"),
        Some(3.0),
        "metrics:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("gatekeep_request_duration_seconds_bucket{le=\"+Inf\"} 3"),
        "expected histogram +Inf bucket count of 3, got:\n{metrics_text}"
    );

    Ok(())
}

#[derive(Clone)]
struct HoldState {
    entered_tx: mpsc::UnboundedSender<()>,
    release: Arc<Notify>,
}

async fn hold_handler(
    State(state): State<HoldState>,
) -> (
    StatusCode,
    [(header::HeaderName, &'static str); 1],
    &'static str,
) {
    let _ = state.entered_tx.send(());
    state.release.notified().await;
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"id":"1","object":"chat.completion","choices":[]}"#,
    )
}

#[tokio::test]
async fn metrics_should_track_live_active_requests_and_count_503_load_shed_as_rejected()
-> Result<(), Box<dyn Error>> {
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let upstream = TestServer::spawn(Router::new().fallback(hold_handler).with_state(HoldState {
        entered_tx,
        release: Arc::clone(&release),
    }))
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 0,
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let chat_url = format!("{}/v1/chat/completions", gateway.base_url);
    let metrics_url = format!("{}/metrics", gateway.base_url);

    let in_flight = {
        let client = client.clone();
        let chat_url = chat_url.clone();
        tokio::spawn(async move {
            client
                .post(chat_url)
                .json(&valid_chat_payload(false))
                .send()
                .await
        })
    };

    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("request did not reach upstream")
        .expect("entered channel open");

    // Overflow request is shed with 503 while 1 request is active.
    let shed = client
        .post(&chat_url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_eq!(shed.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

    let during_text = client.get(&metrics_url).send().await?.text().await?;
    assert_eq!(
        parse_metric_value(&during_text, "gatekeep_active_requests"),
        Some(1.0),
        "expected active_requests=1 while in flight:\n{during_text}"
    );
    assert_eq!(
        parse_metric_value(&during_text, "gatekeep_requests_rejected_total"),
        Some(1.0),
        "expected shed 503 to increment rejected_total:\n{during_text}"
    );

    release.notify_one();
    assert_eq!(in_flight.await??.status(), reqwest::StatusCode::OK);

    let after_text = client.get(&metrics_url).send().await?.text().await?;
    assert_eq!(
        parse_metric_value(&after_text, "gatekeep_active_requests"),
        Some(0.0),
        "expected active_requests=0 after completion:\n{after_text}"
    );
    assert_eq!(
        parse_metric_value(&after_text, "gatekeep_requests_completed_total"),
        Some(1.0),
        "metrics:\n{after_text}"
    );

    Ok(())
}

#[tokio::test]
async fn metrics_active_requests_gauge_should_remain_elevated_until_sse_stream_ends()
-> Result<(), Box<dyn Error>> {
    let finish_stream = Arc::new(Notify::new());
    let finish_clone = Arc::clone(&finish_stream);

    let upstream = RawTcpServer::spawn(move |mut socket| async move {
        let mut buf = [0_u8; 1024];
        let _ = socket.read(&mut buf).await;
        let chunk_1 =
            "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n";
        let _ = socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:X}\r\n{chunk_1}\r\n",
                    chunk_1.len()
                )
                .as_bytes(),
            )
            .await;
        let _ = socket.flush().await;

        finish_clone.notified().await;
        let done = "data: [DONE]\n\n";
        let _ = socket
            .write_all(format!("{:X}\r\n{done}\r\n0\r\n\r\n", done.len()).as_bytes())
            .await;
        let _ = socket.flush().await;
    })
    .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut stream_resp = client
        .post(format!("{}/v1/chat/completions", gateway.base_url))
        .json(&valid_chat_payload(true))
        .send()
        .await?;
    let _ = stream_resp.chunk().await?.expect("first SSE chunk");

    let open_metrics = client
        .get(format!("{}/metrics", gateway.base_url))
        .send()
        .await?
        .text()
        .await?;
    assert_eq!(
        parse_metric_value(&open_metrics, "gatekeep_active_requests"),
        Some(1.0),
        "SSE stream must keep gatekeep_active_requests=1 until finished:\n{open_metrics}"
    );

    finish_stream.notify_one();
    while stream_resp.chunk().await?.is_some() {}
    tokio::task::yield_now().await;

    let closed_metrics = client
        .get(format!("{}/metrics", gateway.base_url))
        .send()
        .await?
        .text()
        .await?;
    assert_eq!(
        parse_metric_value(&closed_metrics, "gatekeep_active_requests"),
        Some(0.0),
        "metrics:\n{closed_metrics}"
    );
    assert_eq!(
        parse_metric_value(&closed_metrics, "gatekeep_requests_completed_total"),
        Some(1.0),
        "metrics:\n{closed_metrics}"
    );

    Ok(())
}

#[tokio::test]
async fn requests_should_preserve_client_x_request_id_or_generate_one_when_missing()
-> Result<(), Box<dyn Error>> {
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel::<Option<String>>();
    let upstream =
        TestServer::spawn(
            Router::new()
                .fallback(
                    |State(tx): State<mpsc::UnboundedSender<Option<String>>>,
                     headers: HeaderMap| async move {
                        let req_id = headers
                            .get("x-request-id")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let _ = tx.send(req_id);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            r#"{"id":"1","object":"chat.completion","choices":[]}"#,
                        )
                    },
                )
                .with_state(seen_tx),
        )
        .await?;

    let gateway =
        TestServer::spawn(build_router(GatewayConfig::new(upstream.base_url.clone()))).await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let chat_url = format!("{}/v1/chat/completions", gateway.base_url);

    // 1. Client provides x-request-id -> preserved in response and forwarded to upstream.
    let explicit_resp = client
        .post(&chat_url)
        .header("x-request-id", "client-req-42")
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_eq!(
        explicit_resp
            .headers()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok()),
        Some("client-req-42")
    );
    assert_eq!(
        seen_rx.try_recv().expect("upstream hit"),
        Some("client-req-42".to_owned())
    );

    // 2. Client omits x-request-id -> gateway generates one and forwards it.
    let generated_resp = client
        .post(&chat_url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    let generated_id = generated_resp
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    assert!(
        !generated_id.is_empty(),
        "expected gateway to generate non-empty x-request-id header"
    );
    assert_eq!(
        seen_rx.try_recv().expect("upstream hit"),
        Some(generated_id)
    );

    Ok(())
}

struct RunningGatewayProcess {
    child: Child,
}

impl Drop for RunningGatewayProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::test]
async fn binary_structured_logs_should_record_request_path_without_logging_prompt_or_response_body()
-> Result<(), Box<dyn Error>> {
    let secret_prompt = "TOP_SECRET_PROMPT_TOKEN_991122";
    let secret_reply = "TOP_SECRET_ASSISTANT_OUTPUT_774411";

    let upstream_body = serde_json::to_string(&json!({
        "id": "chatcmpl-privacy",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": secret_reply },
            "finish_reason": "stop"
        }]
    }))?;

    let upstream = TestServer::spawn(Router::new().fallback(move || {
        let body = upstream_body.clone();
        async move {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                body,
            )
        }
    }))
    .await?;

    let mut child = Command::new(env!("CARGO_BIN_EXE_gatekeep"))
        .env_clear()
        .env("GATEKEEP_LISTEN_ADDR", "127.0.0.1:0")
        .env("GATEKEEP_UPSTREAM_BASE_URL", &upstream.base_url)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let mut proc_guard = RunningGatewayProcess { child };

    let (bound_url, mut stdout_reader) = tokio::time::timeout(
        Duration::from_millis(500),
        tokio::task::spawn_blocking(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            reader.read_line(&mut line)?;
            let url = line
                .split_whitespace()
                .find(|t| t.starts_with("http://"))
                .unwrap_or_default()
                .to_owned();
            Ok::<_, std::io::Error>((url, reader))
        }),
    )
    .await
    .expect("timed out waiting for gateway startup")??;
    assert!(!bound_url.is_empty(), "expected bound http:// URL");

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client
        .post(format!("{bound_url}/v1/chat/completions"))
        .header("x-request-id", "trace-privacy-check-01")
        .json(&json!({
            "model": "qwen-0.5b",
            "messages": [{ "role": "user", "content": secret_prompt }]
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    // Stop the binary so pipes reach EOF cleanly, then inspect combined logs.
    let _ = proc_guard.child.kill();
    let _ = proc_guard.child.wait();

    let combined_logs = tokio::task::spawn_blocking(move || {
        let mut out_rest = String::new();
        let _ = stdout_reader.read_to_string(&mut out_rest);
        let mut err_rest = String::new();
        let _ = stderr.read_to_string(&mut err_rest);
        format!("{out_rest}\n{err_rest}")
    })
    .await?;

    assert!(
        combined_logs.contains("/v1/chat/completions")
            && combined_logs.contains("trace-privacy-check-01"),
        "expected structured request log with path and request_id, got:\n{combined_logs}"
    );
    assert!(
        !combined_logs.contains(secret_prompt),
        "prompt contents must never be logged by default! Logs:\n{combined_logs}"
    );
    assert!(
        !combined_logs.contains(secret_reply),
        "response contents must never be logged by default! Logs:\n{combined_logs}"
    );

    Ok(())
}
