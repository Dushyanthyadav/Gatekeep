//! Integration tests for admission control, bounded queueing, queue-wait timeouts,
//! and full-lifetime streaming capacity tracking (`503 Service Unavailable`).

mod common;

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
};
use common::TestServer;
use gatekeep::{GatewayConfig, build_router};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Notify, mpsc, oneshot},
    task::JoinHandle,
};

fn valid_chat_payload(stream: bool) -> Value {
    json!({
        "model": "qwen-0.5b",
        "messages": [{ "role": "user", "content": "Hello" }],
        "stream": stream
    })
}

async fn assert_service_unavailable_json(
    response: reqwest::Response,
) -> Result<(), Box<dyn Error>> {
    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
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
        "expected non-empty error.message in 503 response, got {body}"
    );
    Ok(())
}

#[derive(Clone)]
struct GatedUpstreamState {
    in_flight: Arc<AtomicUsize>,
    max_in_flight: Arc<AtomicUsize>,
    total_hits: Arc<AtomicUsize>,
    entered_tx: mpsc::UnboundedSender<()>,
    release: Arc<Notify>,
}

impl GatedUpstreamState {
    fn new() -> (Self, mpsc::UnboundedReceiver<()>) {
        let (entered_tx, entered_rx) = mpsc::unbounded_channel();
        let state = Self {
            in_flight: Arc::new(AtomicUsize::new(0)),
            max_in_flight: Arc::new(AtomicUsize::new(0)),
            total_hits: Arc::new(AtomicUsize::new(0)),
            entered_tx,
            release: Arc::new(Notify::new()),
        };
        (state, entered_rx)
    }
}

async fn gated_completion_handler(
    State(state): State<GatedUpstreamState>,
) -> (
    StatusCode,
    [(header::HeaderName, &'static str); 1],
    &'static str,
) {
    state.total_hits.fetch_add(1, Ordering::SeqCst);
    let current = state.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    state.max_in_flight.fetch_max(current, Ordering::SeqCst);
    let _ = state.entered_tx.send(());

    state.release.notified().await;

    state.in_flight.fetch_sub(1, Ordering::SeqCst);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"id":"chatcmpl-ok","object":"chat.completion","choices":[]}"#,
    )
}

#[tokio::test]
async fn active_upstream_requests_should_never_exceed_configured_limit()
-> Result<(), Box<dyn Error>> {
    let (upstream_state, mut entered_rx) = GatedUpstreamState::new();
    let upstream = TestServer::spawn(
        Router::new()
            .fallback(gated_completion_handler)
            .with_state(upstream_state.clone()),
    )
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 1,
        max_queue_wait: Duration::from_secs(2),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("{}/v1/chat/completions", gateway.base_url);

    let first_task = {
        let client = client.clone();
        let url = url.clone();
        tokio::spawn(async move {
            client
                .post(url)
                .json(&valid_chat_payload(false))
                .send()
                .await
        })
    };

    // Wait for Request 1 to enter the upstream and occupy the single active slot.
    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("first request did not reach upstream")
        .expect("entered channel open");

    let second_task = {
        let client = client.clone();
        let url = url.clone();
        tokio::spawn(async move {
            client
                .post(url)
                .json(&valid_chat_payload(false))
                .send()
                .await
        })
    };

    // Request 2 must wait in the gateway queue and NOT enter the upstream while Request 1 is active.
    let premature_entry = tokio::time::timeout(Duration::from_millis(50), entered_rx.recv()).await;
    assert!(
        premature_entry.is_err(),
        "second request entered upstream while active limit (1) was already saturated \
         (max_in_flight = {})",
        upstream_state.max_in_flight.load(Ordering::SeqCst)
    );

    // Release Request 1; Request 2 should now be admitted into the upstream.
    upstream_state.release.notify_one();
    let first_resp = first_task.await??;
    assert_eq!(first_resp.status(), reqwest::StatusCode::OK);

    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("queued second request was not admitted after first completed")
        .expect("entered channel open");

    upstream_state.release.notify_one();
    let second_resp = second_task.await??;
    assert_eq!(second_resp.status(), reqwest::StatusCode::OK);

    assert_eq!(upstream_state.max_in_flight.load(Ordering::SeqCst), 1);
    assert_eq!(upstream_state.total_hits.load(Ordering::SeqCst), 2);

    Ok(())
}

#[tokio::test]
async fn request_beyond_zero_queue_capacity_should_be_rejected_promptly_with_503()
-> Result<(), Box<dyn Error>> {
    let (upstream_state, mut entered_rx) = GatedUpstreamState::new();
    let upstream = TestServer::spawn(
        Router::new()
            .fallback(gated_completion_handler)
            .with_state(upstream_state.clone()),
    )
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 0,
        max_queue_wait: Duration::from_secs(2),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("{}/v1/chat/completions", gateway.base_url);

    let active_task = {
        let client = client.clone();
        let url = url.clone();
        tokio::spawn(async move {
            client
                .post(url)
                .json(&valid_chat_payload(false))
                .send()
                .await
        })
    };

    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("active request did not reach upstream")
        .expect("entered channel open");

    let shed_response = tokio::time::timeout(
        Duration::from_millis(200),
        client.post(&url).json(&valid_chat_payload(false)).send(),
    )
    .await
    .expect("overflow request was not rejected promptly")?;

    assert_service_unavailable_json(shed_response).await?;
    assert_eq!(
        upstream_state.total_hits.load(Ordering::SeqCst),
        1,
        "shed request must never contact upstream"
    );

    upstream_state.release.notify_one();
    let first_resp = active_task.await??;
    assert_eq!(first_resp.status(), reqwest::StatusCode::OK);

    Ok(())
}

#[tokio::test]
async fn request_exceeding_nonzero_queue_capacity_should_be_rejected_promptly_with_503()
-> Result<(), Box<dyn Error>> {
    let (upstream_state, mut entered_rx) = GatedUpstreamState::new();
    let upstream = TestServer::spawn(
        Router::new()
            .fallback(gated_completion_handler)
            .with_state(upstream_state.clone()),
    )
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 1,
        max_queue_wait: Duration::from_secs(5),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("{}/v1/chat/completions", gateway.base_url);

    // 1. Saturate the single active slot.
    let first_task = {
        let client = client.clone();
        let url = url.clone();
        tokio::spawn(async move {
            client
                .post(url)
                .json(&valid_chat_payload(false))
                .send()
                .await
        })
    };
    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("first request did not reach upstream")
        .expect("entered channel open");

    // 2. Spawn two more concurrent requests: one fills the single queue slot, the other overflows.
    let (done_tx, mut done_rx) =
        mpsc::unbounded_channel::<Result<reqwest::Response, reqwest::Error>>();
    for _ in 0..2 {
        let client = client.clone();
        let url = url.clone();
        let done_tx = done_tx.clone();
        tokio::spawn(async move {
            let result = client
                .post(url)
                .json(&valid_chat_payload(false))
                .send()
                .await;
            let _ = done_tx.send(result);
        });
    }
    drop(done_tx);

    // Whichever request arrived third must promptly finish with 503 while Request 1 is still active.
    let shed_response = tokio::time::timeout(Duration::from_millis(250), done_rx.recv())
        .await
        .expect("overflowing third request did not receive prompt 503 while queue was full")
        .expect("result channel open")?;

    assert_service_unavailable_json(shed_response).await?;
    assert_eq!(upstream_state.total_hits.load(Ordering::SeqCst), 1);

    // Release Request 1, then admit and release the queued request.
    upstream_state.release.notify_one();
    assert_eq!(first_task.await??.status(), reqwest::StatusCode::OK);

    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("queued request did not enter upstream after release")
        .expect("entered channel open");
    upstream_state.release.notify_one();

    let queued_response = tokio::time::timeout(Duration::from_millis(250), done_rx.recv())
        .await
        .expect("queued request did not finish after release")
        .expect("result channel open")?;
    assert_eq!(queued_response.status(), reqwest::StatusCode::OK);

    assert_eq!(upstream_state.total_hits.load(Ordering::SeqCst), 2);
    assert_eq!(upstream_state.max_in_flight.load(Ordering::SeqCst), 1);

    Ok(())
}

#[tokio::test]
async fn queued_request_exceeding_max_queue_wait_should_return_503_without_calling_upstream()
-> Result<(), Box<dyn Error>> {
    let (upstream_state, mut entered_rx) = GatedUpstreamState::new();
    let upstream = TestServer::spawn(
        Router::new()
            .fallback(gated_completion_handler)
            .with_state(upstream_state.clone()),
    )
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 1,
        max_queue_wait: Duration::from_millis(40),
        upstream_timeout: Duration::from_secs(5),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("{}/v1/chat/completions", gateway.base_url);

    let active_task = {
        let client = client.clone();
        let url = url.clone();
        tokio::spawn(async move {
            client
                .post(url)
                .json(&valid_chat_payload(false))
                .send()
                .await
        })
    };
    tokio::time::timeout(Duration::from_millis(250), entered_rx.recv())
        .await
        .expect("active request did not reach upstream")
        .expect("entered channel open");

    // Enters the queue and times out after max_queue_wait (40ms) while active_task holds capacity.
    let timed_out_in_queue = tokio::time::timeout(
        Duration::from_millis(250),
        client.post(&url).json(&valid_chat_payload(false)).send(),
    )
    .await
    .expect("queued request did not expire within 250ms")?;

    assert_service_unavailable_json(timed_out_in_queue).await?;
    assert_eq!(
        upstream_state.total_hits.load(Ordering::SeqCst),
        1,
        "expired queued request must never reach upstream"
    );

    upstream_state.release.notify_one();
    assert_eq!(active_task.await??.status(), reqwest::StatusCode::OK);

    Ok(())
}

struct MultiConnSseUpstream {
    base_url: String,
    handle: JoinHandle<()>,
}

impl Drop for MultiConnSseUpstream {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_sse_then_json_upstream<F, Fut>(
    finish_or_cancel: F,
) -> Result<MultiConnSseUpstream, Box<dyn Error>>
where
    F: FnOnce(tokio::net::TcpStream) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let mut first_handler = Some(finish_or_cancel);

    let handle = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            if let Some(run_first) = first_handler.take() {
                tokio::spawn(async move {
                    let mut buf = [0_u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let chunk_1 = "data: {\"id\":\"1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n";
                    let _ = sock
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:X}\r\n{chunk_1}\r\n",
                                chunk_1.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                    let _ = sock.flush().await;
                    run_first(sock).await;
                });
            } else {
                tokio::spawn(async move {
                    let mut buf = [0_u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let body = r#"{"id":"2","object":"chat.completion","choices":[]}"#;
                    let _ = sock
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                });
            }
        }
    });

    Ok(MultiConnSseUpstream {
        base_url: format!("http://{addr}"),
        handle,
    })
}

#[tokio::test]
async fn streaming_request_should_hold_active_slot_until_stream_finishes()
-> Result<(), Box<dyn Error>> {
    let finish_stream = Arc::new(Notify::new());
    let finish_clone = Arc::clone(&finish_stream);

    let upstream = spawn_sse_then_json_upstream(move |mut sock| async move {
        finish_clone.notified().await;
        let done = "data: [DONE]\n\n";
        let _ = sock
            .write_all(format!("{:X}\r\n{done}\r\n0\r\n\r\n", done.len()).as_bytes())
            .await;
        let _ = sock.flush().await;
    })
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 0,
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("{}/v1/chat/completions", gateway.base_url);

    let mut stream_resp = client
        .post(&url)
        .json(&valid_chat_payload(true))
        .send()
        .await?;
    assert_eq!(stream_resp.status(), reqwest::StatusCode::OK);
    let _first_chunk = stream_resp.chunk().await?.expect("first SSE chunk");

    // While the SSE stream is still open, the active slot MUST remain held -> immediate 503.
    let while_open = client
        .post(&url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_service_unavailable_json(while_open).await?;

    // Finish the SSE stream and drain it completely.
    finish_stream.notify_one();
    while stream_resp.chunk().await?.is_some() {}

    // Now the active slot must be released -> next request succeeds with 200 OK.
    let after_finished = client
        .post(&url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_eq!(after_finished.status(), reqwest::StatusCode::OK);

    Ok(())
}

#[tokio::test]
async fn streaming_request_should_release_active_slot_when_client_disconnects()
-> Result<(), Box<dyn Error>> {
    let client_dropped = Arc::new(Notify::new());
    let (upstream_closed_tx, upstream_closed_rx) = oneshot::channel::<()>();
    let notify_clone = Arc::clone(&client_dropped);

    let upstream = spawn_sse_then_json_upstream(move |mut sock| async move {
        notify_clone.notified().await;
        loop {
            let probe = "data: {\"keepalive\":true}\n\n";
            if sock
                .write_all(format!("{:X}\r\n{probe}\r\n", probe.len()).as_bytes())
                .await
                .is_err()
            {
                let _ = upstream_closed_tx.send(());
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;

    let gateway = TestServer::spawn(build_router(GatewayConfig {
        max_active_requests: 1,
        max_queued_requests: 0,
        max_queue_wait: Duration::from_millis(500),
        ..GatewayConfig::new(upstream.base_url.clone())
    }))
    .await?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("{}/v1/chat/completions", gateway.base_url);

    let mut stream_resp = client
        .post(&url)
        .json(&valid_chat_payload(true))
        .send()
        .await?;
    let _ = stream_resp.chunk().await?.expect("initial SSE chunk");

    // Capacity is held while the client is still connected -> 503.
    let while_connected = client
        .post(&url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_service_unavailable_json(while_connected).await?;

    // Disconnect downstream client mid-stream.
    drop(stream_resp);
    client_dropped.notify_one();
    tokio::time::timeout(Duration::from_millis(500), upstream_closed_rx)
        .await
        .expect("upstream stream was not cancelled on client disconnect")?;

    // Give the gateway task a yield to drop the stream permit, then verify a fresh request succeeds.
    tokio::task::yield_now().await;
    let follow_up = client
        .post(&url)
        .json(&valid_chat_payload(false))
        .send()
        .await?;
    assert_eq!(follow_up.status(), reqwest::StatusCode::OK);

    Ok(())
}
