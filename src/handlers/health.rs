//! Operational endpoints owned by the gateway: `GET /health` and `GET /ready`.

use axum::{Json, extract::State, http::StatusCode};

use crate::{models::responses::StatusBody, state::SharedState};

/// `GET /health`: reports that the gateway process is running.
///
/// Never contacts the upstream, so a slow or down model server cannot make a
/// healthy gateway look dead to a process supervisor.
pub(crate) async fn health() -> Json<StatusBody> {
    Json(StatusBody::OK)
}

/// `GET /ready`: reports whether the configuration is valid and the upstream
/// readiness probe succeeds.
pub(crate) async fn ready(State(state): State<SharedState>) -> (StatusCode, Json<StatusBody>) {
    let is_ready = match state.upstream() {
        Ok(upstream) => upstream.is_ready().await,
        Err(_config_error) => false,
    };

    if is_ready {
        (StatusCode::OK, Json(StatusBody::READY))
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, Json(StatusBody::NOT_READY))
    }
}
