//! Client for the single configured upstream inference server.

use std::time::Duration;

use axum::{
    body::{Body, Bytes},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};

use super::{admission::ActivePermit, streaming};
use crate::models::chat::ResponseMode;

/// Why a request to the upstream failed to produce a usable HTTP response.
#[derive(Debug)]
pub(crate) enum UpstreamError {
    /// The upstream did not answer within the configured timeout.
    Timeout,
    /// The connection failed, or the upstream sent invalid HTTP.
    Transport(reqwest::Error),
}

impl From<reqwest::Error> for UpstreamError {
    fn from(err: reqwest::Error) -> Self {
        if err.is_timeout() {
            Self::Timeout
        } else {
            Self::Transport(err)
        }
    }
}

/// An upstream response, relayed to the client unchanged.
///
/// This includes upstream HTTP errors such as `404`: those are valid responses
/// and are passed through as-is, not turned into gateway errors.
#[derive(Debug)]
pub(crate) struct UpstreamResponse {
    status: StatusCode,
    content_type: Option<HeaderValue>,
    body: Body,
}

impl IntoResponse for UpstreamResponse {
    fn into_response(self) -> Response {
        let mut response = Response::new(self.body);
        *response.status_mut() = self.status;
        if let Some(content_type) = self.content_type {
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, content_type);
        }
        response
    }
}

/// Sends requests to the upstream and enforces the configured timeout.
#[derive(Debug)]
pub(crate) struct UpstreamClient {
    http: reqwest::Client,
    chat_completions_url: String,
    models_url: String,
    health_url: String,
    timeout: Duration,
}

impl UpstreamClient {
    /// Creates a client for `base_url`.
    ///
    /// `base_url` must already have passed `GatewayConfig::validate`.
    pub(crate) fn new(base_url: &str, timeout: Duration) -> Self {
        let base_url = base_url.trim_end_matches('/');
        Self {
            http: reqwest::Client::new(),
            chat_completions_url: format!("{base_url}/v1/chat/completions"),
            models_url: format!("{base_url}/v1/models"),
            health_url: format!("{base_url}/health"),
            timeout,
        }
    }

    /// Probes the upstream's `GET /health`. Returns `true` only for a `2xx` answer in time.
    pub(crate) async fn is_ready(&self) -> bool {
        let probe = async {
            self.http
                .get(&self.health_url)
                .send()
                .await
                .map_err(UpstreamError::from)
        };

        with_timeout(self.timeout, probe)
            .await
            .is_ok_and(|response| response.status().is_success())
    }

    /// Fetches the upstream's `GET /v1/models` catalog.
    pub(crate) async fn fetch_models(&self) -> Result<UpstreamResponse, UpstreamError> {
        self.send_buffered(self.http.get(&self.models_url)).await
    }

    /// Forwards a validated chat-completion body to the upstream while holding `permit`.
    pub(crate) async fn forward_chat(
        &self,
        body: Bytes,
        content_type: Option<HeaderValue>,
        mode: ResponseMode,
        request_id: HeaderValue,
        permit: ActivePermit,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let mut request = self
            .http
            .post(&self.chat_completions_url)
            .header("x-request-id", request_id)
            .body(body);
        if let Some(content_type) = content_type {
            request = request.header(header::CONTENT_TYPE, content_type);
        }

        match mode {
            ResponseMode::Buffered => {
                let result = self.send_buffered(request).await;
                drop(permit);
                result
            }
            ResponseMode::Streaming => self.send_streaming(request, permit).await,
        }
    }

    /// Waits for the full upstream body. The timeout covers headers *and* body,
    /// so an upstream that stalls mid-body still yields a timeout.
    async fn send_buffered(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let exchange = async {
            let response = request.send().await?;
            let status = response.status();
            let content_type = content_type_of(&response);
            let bytes = response.bytes().await?;

            Ok(UpstreamResponse {
                status,
                content_type,
                body: Body::from(bytes),
            })
        };

        with_timeout(self.timeout, exchange).await
    }

    /// Waits only for the upstream headers, then relays the body chunk by chunk.
    /// `permit` moves into the streaming pump so capacity stays held until the stream ends.
    async fn send_streaming(
        &self,
        request: reqwest::RequestBuilder,
        permit: ActivePermit,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let send = async { request.send().await.map_err(UpstreamError::from) };
        let response = with_timeout(self.timeout, send).await?;

        Ok(UpstreamResponse {
            status: response.status(),
            content_type: content_type_of(&response),
            body: streaming::relay(response, self.timeout, permit),
        })
    }
}

/// Runs `future`, failing with [`UpstreamError::Timeout`] if it takes longer than `limit`.
async fn with_timeout<T>(
    limit: Duration,
    future: impl std::future::Future<Output = Result<T, UpstreamError>>,
) -> Result<T, UpstreamError> {
    tokio::time::timeout(limit, future)
        .await
        .unwrap_or(Err(UpstreamError::Timeout))
}

fn content_type_of(response: &reqwest::Response) -> Option<HeaderValue> {
    response.headers().get(header::CONTENT_TYPE).cloned()
}
