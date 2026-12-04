//! Maps URL paths to request handlers.

use std::sync::Arc;

use axum::{
    Router,
    routing::{get, post},
};

use crate::{
    config::GatewayConfig,
    handlers::{chat, health, models},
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
        .route("/v1/chat/completions", post(chat::chat_completions))
        .with_state(state)
}
