//! Failures the gateway reports to clients, and how they become HTTP responses.
//!
//! Every gateway-generated error uses the same OpenAI-style JSON envelope:
//! `{"error": {"message": "...", "type": "..."}}`.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};

use crate::{
    config::ConfigError,
    models::{chat::InvalidChatRequest, responses::ErrorBody},
    services::{admission::AdmissionRejected, upstream::UpstreamError},
};

/// An error produced by the gateway itself (as opposed to an upstream HTTP error,
/// which is passed through to the client unchanged).
#[derive(Debug)]
pub(crate) enum ApiError {
    /// The client's request failed validation (`400 Bad Request`).
    InvalidRequest(String),
    /// The upstream is unreachable, sent an unusable response, or the gateway
    /// is misconfigured (`502 Bad Gateway`).
    BadGateway(String),
    /// The gateway is overloaded (queue full or queue-wait timeout expired; `503 Service Unavailable`).
    ServiceUnavailable(&'static str),
    /// The upstream did not respond within the configured timeout (`504 Gateway Timeout`).
    GatewayTimeout,
}

impl ApiError {
    /// The gateway cannot reach any upstream because its configuration is invalid.
    pub(crate) fn misconfigured(err: &ConfigError) -> Self {
        Self::BadGateway(format!("invalid gateway configuration: {err}"))
    }

    fn status(&self) -> StatusCode {
        match self {
            Self::InvalidRequest(_) => StatusCode::BAD_REQUEST,
            Self::BadGateway(_) => StatusCode::BAD_GATEWAY,
            Self::ServiceUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::GatewayTimeout => StatusCode::GATEWAY_TIMEOUT,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "invalid_request_error",
            Self::BadGateway(_) => "bad_gateway",
            Self::ServiceUnavailable(_) => "overloaded",
            Self::GatewayTimeout => "gateway_timeout",
        }
    }

    fn message(&self) -> &str {
        match self {
            Self::InvalidRequest(message) | Self::BadGateway(message) => message,
            Self::ServiceUnavailable(message) => message,
            Self::GatewayTimeout => "upstream request timed out",
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorBody::new(self.kind(), self.message());
        (self.status(), Json(body)).into_response()
    }
}

impl From<InvalidChatRequest> for ApiError {
    fn from(err: InvalidChatRequest) -> Self {
        Self::InvalidRequest(err.to_string())
    }
}

impl From<AdmissionRejected> for ApiError {
    fn from(rejected: AdmissionRejected) -> Self {
        match rejected {
            AdmissionRejected::QueueFull => {
                Self::ServiceUnavailable("gateway overloaded: admission queue is full")
            }
            AdmissionRejected::QueueTimeout => {
                Self::ServiceUnavailable("gateway overloaded: timed out waiting in admission queue")
            }
        }
    }
}

impl From<UpstreamError> for ApiError {
    fn from(err: UpstreamError) -> Self {
        match err {
            UpstreamError::Timeout => Self::GatewayTimeout,
            UpstreamError::Transport(source) => {
                Self::BadGateway(format!("upstream request failed: {source}"))
            }
        }
    }
}
