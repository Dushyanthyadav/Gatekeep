//! `GET /metrics`.

use axum::{extract::State, http::header, response::IntoResponse};

use crate::state::SharedState;

/// Exposes gateway request metrics in Prometheus text format.
pub(crate) async fn metrics(State(state): State<SharedState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics().render(),
    )
}
