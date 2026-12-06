//! Maps URL paths to request handlers.

use std::sync::Arc;

use axum::{
    Router, middleware,
    routing::{get, post},
};

use crate::{
    config::GatewayConfig,
    handlers::{chat, health, metrics, models},
    observability,
    state::AppState,
};

/// Builds the Axum [`Router`] for the gateway.
///
/// The router is always built, even when `config` is invalid, so that `/health`
/// keeps answering. In that case `/ready` reports `503` and chat requests get `502`.
pub fn build_router(config: GatewayConfig) -> Router {
    let state = Arc::new(AppState::new(&config));

    Router::new()
        .route("/health", get(health::health))
        .route("/ready", get(health::ready))
        .route("/v1/models", get(models::list_models))
        .route(
            "/v1/chat/completions",
            post(chat::chat_completions).layer(middleware::from_fn_with_state(
                Arc::clone(&state),
                observability::track_chat_request,
            )),
        )
        .route("/metrics", get(metrics::metrics))
        .with_state(state)
}
