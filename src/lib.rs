//! HTTP gateway for forwarding OpenAI-style chat-completion requests to a configured upstream.

use std::{
    borrow::Cow,
    error::Error,
    fmt, io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

/// Error returned when loading or validating [`GatewayConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    /// Creates a new configuration error with a human-readable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for ConfigError {}

/// Configuration for running the gateway server and building its HTTP router.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayConfig {
    /// Local socket address for the gateway HTTP server to bind (defaults to `127.0.0.1:3000`).
    pub listen_addr: SocketAddr,
    /// Base URL of the upstream OpenAI-compatible inference server (defaults to `http://127.0.0.1:8000`).
    pub upstream_base_url: String,
    /// Maximum number of concurrent active upstream requests (defaults to `16`).
    pub max_active_requests: usize,
    /// Maximum number of requests allowed to wait in the admission queue (defaults to `32`).
    pub max_queued_requests: usize,
    /// Maximum duration a request may wait in the admission queue (defaults to `2s`).
    pub max_queue_wait: Duration,
    /// Maximum duration allowed for an upstream request before returning `504 Gateway Timeout` (defaults to `30s`).
    pub upstream_timeout: Duration,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self::new("http://127.0.0.1:8000")
    }
}

impl GatewayConfig {
    /// Creates a [`GatewayConfig`] for `upstream_base_url` with default operational limits.
    pub fn new(upstream_base_url: impl Into<String>) -> Self {
        Self {
            listen_addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 3000)),
            upstream_base_url: upstream_base_url.into(),
            max_active_requests: 16,
            max_queued_requests: 32,
            max_queue_wait: Duration::from_secs(2),
            upstream_timeout: Duration::from_secs(30),
        }
    }

    /// Loads and validates [`GatewayConfig`] from process environment variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_pairs(std::env::vars())
    }

    /// Loads and validates [`GatewayConfig`] from `(key, value)` environment pairs.
    pub fn from_pairs<I, K, V>(vars: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut config = Self::default();

        for (key, value) in vars {
            let key = key.as_ref();
            let value = value.as_ref();

            match key {
                "GATEKEEP_LISTEN_ADDR" => {
                    config.listen_addr = value.parse::<SocketAddr>().map_err(|err| {
                        ConfigError::new(format!("invalid GATEKEEP_LISTEN_ADDR {value:?}: {err}"))
                    })?;
                }
                "GATEKEEP_UPSTREAM_BASE_URL" => {
                    config.upstream_base_url = value.to_owned();
                }
                "GATEKEEP_MAX_ACTIVE_REQUESTS" => {
                    config.max_active_requests = value.parse::<usize>().map_err(|err| {
                        ConfigError::new(format!(
                            "invalid GATEKEEP_MAX_ACTIVE_REQUESTS {value:?}: {err}"
                        ))
                    })?;
                }
                "GATEKEEP_MAX_QUEUED_REQUESTS" => {
                    config.max_queued_requests = value.parse::<usize>().map_err(|err| {
                        ConfigError::new(format!(
                            "invalid GATEKEEP_MAX_QUEUED_REQUESTS {value:?}: {err}"
                        ))
                    })?;
                }
                "GATEKEEP_MAX_QUEUE_WAIT_MS" => {
                    let millis = value.parse::<u64>().map_err(|err| {
                        ConfigError::new(format!(
                            "invalid GATEKEEP_MAX_QUEUE_WAIT_MS {value:?}: {err}"
                        ))
                    })?;
                    config.max_queue_wait = Duration::from_millis(millis);
                }
                "GATEKEEP_UPSTREAM_TIMEOUT_MS" => {
                    let millis = value.parse::<u64>().map_err(|err| {
                        ConfigError::new(format!(
                            "invalid GATEKEEP_UPSTREAM_TIMEOUT_MS {value:?}: {err}"
                        ))
                    })?;
                    config.upstream_timeout = Duration::from_millis(millis);
                }
                _ => {}
            }
        }

        config.validate()?;
        Ok(config)
    }

    /// Validates all configuration invariants required before starting the gateway.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if UpstreamEndpoints::from_base_url(&self.upstream_base_url).is_none() {
            return Err(ConfigError::new(format!(
                "invalid GATEKEEP_UPSTREAM_BASE_URL (upstream_base_url): {:?}",
                self.upstream_base_url
            )));
        }

        if self.max_active_requests == 0 {
            return Err(ConfigError::new(
                "GATEKEEP_MAX_ACTIVE_REQUESTS (max_active_requests) must be greater than 0",
            ));
        }

        if self.max_queue_wait.is_zero() {
            return Err(ConfigError::new(
                "GATEKEEP_MAX_QUEUE_WAIT_MS (max_queue_wait) must be greater than 0",
            ));
        }

        if self.upstream_timeout.is_zero() {
            return Err(ConfigError::new(
                "GATEKEEP_UPSTREAM_TIMEOUT_MS (upstream_timeout) must be greater than 0",
            ));
        }

        Ok(())
    }
}

#[derive(Debug)]
struct UpstreamEndpoints {
    chat_completions_url: String,
    readiness_url: String,
}

impl UpstreamEndpoints {
    fn from_base_url(raw_base_url: &str) -> Option<Self> {
        let base = raw_base_url.trim_end_matches('/');
        let parsed = reqwest::Url::parse(base).ok()?;
        if !matches!(parsed.scheme(), "http" | "https")
            || !parsed.has_host()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return None;
        }

        Some(Self {
            chat_completions_url: format!("{base}/v1/chat/completions"),
            readiness_url: format!("{base}/health"),
        })
    }
}

#[derive(Debug)]
struct GatewayState {
    client: reqwest::Client,
    endpoints: Option<UpstreamEndpoints>,
    upstream_timeout: Duration,
}

#[derive(Debug, Deserialize)]
struct ChatCompletionRequest<'a> {
    #[serde(borrow)]
    model: Cow<'a, str>,
    #[serde(borrow)]
    messages: Vec<ChatMessage<'a>>,
    #[serde(default)]
    stream: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct ChatMessage<'a> {
    #[serde(borrow)]
    role: Cow<'a, str>,
    #[serde(borrow)]
    content: Cow<'a, str>,
}

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    error: ErrorDetail<'a>,
}

#[derive(Serialize)]
struct ErrorDetail<'a> {
    message: &'a str,
    r#type: &'a str,
}

struct ChannelBodyStream {
    rx: mpsc::Receiver<Result<Bytes, io::Error>>,
}

impl Stream for ChannelBodyStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// Validates the incoming chat-completion JSON body and returns whether SSE streaming was requested.
fn validate_chat_completion_request(body: &[u8]) -> Result<bool, String> {
    let parsed: ChatCompletionRequest<'_> =
        serde_json::from_slice(body).map_err(|err| format!("invalid request JSON: {err}"))?;

    if parsed.model.trim().is_empty() {
        return Err("field `model` must not be empty".to_owned());
    }

    if parsed.messages.is_empty() {
        return Err("field `messages` must contain at least one message".to_owned());
    }

    for msg in &parsed.messages {
        if msg.role.trim().is_empty() {
            return Err("each message must include a non-empty `role`".to_owned());
        }
        let _ = &msg.content;
    }

    Ok(parsed.stream.unwrap_or(false))
}

fn json_error_response(status: StatusCode, error_type: &str, message: &str) -> Response {
    (
        status,
        Json(ErrorEnvelope {
            error: ErrorDetail {
                message,
                r#type: error_type,
            },
        }),
    )
        .into_response()
}

fn response_with_optional_content_type(
    status: StatusCode,
    content_type: Option<HeaderValue>,
    body: Body,
) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    if let Some(content_type) = content_type {
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, content_type);
    }
    response
}

fn map_upstream_error(err: &reqwest::Error) -> Response {
    if err.is_timeout() {
        json_error_response(
            StatusCode::GATEWAY_TIMEOUT,
            "gateway_timeout",
            "upstream request timed out",
        )
    } else {
        json_error_response(
            StatusCode::BAD_GATEWAY,
            "bad_gateway",
            &format!("upstream request failed: {err}"),
        )
    }
}

/// Builds the Axum [`Router`] for the gateway.
pub fn build_router(config: GatewayConfig) -> Router {
    let endpoints = config
        .validate()
        .ok()
        .and_then(|()| UpstreamEndpoints::from_base_url(&config.upstream_base_url));
    let state = Arc::new(GatewayState {
        client: reqwest::Client::new(),
        endpoints,
        upstream_timeout: config.upstream_timeout,
    });

    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/v1/chat/completions", post(forward_chat_completions))
        .with_state(state)
}

async fn health() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"status":"ok"}"#,
    )
}

async fn ready(State(state): State<Arc<GatewayState>>) -> impl IntoResponse {
    let not_ready = (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"status":"not_ready"}"#,
    );

    let Some(endpoints) = &state.endpoints else {
        return not_ready;
    };

    let Ok(Ok(upstream_response)) = tokio::time::timeout(
        state.upstream_timeout,
        state.client.get(&endpoints.readiness_url).send(),
    )
    .await
    else {
        return not_ready;
    };

    if upstream_response.status().is_success() {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"status":"ready"}"#,
        )
    } else {
        not_ready
    }
}

async fn forward_chat_completions(
    State(state): State<Arc<GatewayState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let is_stream = match validate_chat_completion_request(&body) {
        Ok(is_stream) => is_stream,
        Err(message) => {
            return json_error_response(StatusCode::BAD_REQUEST, "invalid_request_error", &message);
        }
    };

    let Some(endpoints) = &state.endpoints else {
        return json_error_response(
            StatusCode::BAD_GATEWAY,
            "bad_gateway",
            "invalid upstream base URL configuration",
        );
    };

    let mut upstream_request = state
        .client
        .post(&endpoints.chat_completions_url)
        .body(body);

    if let Some(content_type) = headers.get(header::CONTENT_TYPE) {
        upstream_request = upstream_request.header(header::CONTENT_TYPE, content_type);
    }

    if is_stream {
        return relay_streaming_response(upstream_request, state.upstream_timeout).await;
    }

    let upstream_exchange = async {
        let upstream_response = upstream_request.send().await?;
        let status = upstream_response.status();
        let content_type = upstream_response
            .headers()
            .get(header::CONTENT_TYPE)
            .cloned();
        let response_bytes = upstream_response.bytes().await?;
        Ok::<_, reqwest::Error>((status, content_type, response_bytes))
    };

    match tokio::time::timeout(state.upstream_timeout, upstream_exchange).await {
        Ok(Ok((status, content_type, response_bytes))) => {
            response_with_optional_content_type(status, content_type, Body::from(response_bytes))
        }
        Ok(Err(err)) => map_upstream_error(&err),
        Err(_) => json_error_response(
            StatusCode::GATEWAY_TIMEOUT,
            "gateway_timeout",
            "upstream request timed out",
        ),
    }
}

async fn relay_streaming_response(
    upstream_request: reqwest::RequestBuilder,
    upstream_timeout: Duration,
) -> Response {
    let mut upstream_response =
        match tokio::time::timeout(upstream_timeout, upstream_request.send()).await {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => return map_upstream_error(&err),
            Err(_) => {
                return json_error_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    "gateway_timeout",
                    "upstream request timed out",
                );
            }
        };

    let status = upstream_response.status();
    let content_type = upstream_response
        .headers()
        .get(header::CONTENT_TYPE)
        .cloned();

    let (chunk_tx, chunk_rx) = mpsc::channel::<Result<Bytes, io::Error>>(16);
    tokio::spawn(async move {
        loop {
            let next_chunk = tokio::select! {
                () = chunk_tx.closed() => break,
                res = tokio::time::timeout(upstream_timeout, upstream_response.chunk()) => res,
            };

            match next_chunk {
                Ok(Ok(Some(chunk))) => {
                    if chunk_tx.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
                Ok(Ok(None)) => break,
                Ok(Err(err)) => {
                    let _ = chunk_tx.send(Err(io::Error::other(err))).await;
                    break;
                }
                Err(_) => {
                    let _ = chunk_tx
                        .send(Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "upstream stream chunk timed out",
                        )))
                        .await;
                    break;
                }
            }
        }
    });

    response_with_optional_content_type(
        status,
        content_type,
        Body::from_stream(ChannelBodyStream { rx: chunk_rx }),
    )
}
