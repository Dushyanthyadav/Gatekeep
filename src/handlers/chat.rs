//! `POST /v1/chat/completions`.

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, header},
};

use crate::{
    error::ApiError, models::chat::validate_chat_request, services::upstream::UpstreamResponse,
    state::SharedState,
};

/// Validates the chat-completion request, acquires an admission-control permit,
/// and forwards the original body to the upstream.
pub(crate) async fn chat_completions(
    State(state): State<SharedState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<UpstreamResponse, ApiError> {
    let mode = validate_chat_request(&body)?;
    let upstream = state.upstream().map_err(ApiError::misconfigured)?;
    let permit = state.admission().acquire().await?;
    let content_type = headers.get(header::CONTENT_TYPE).cloned();

    let response = upstream
        .forward_chat(body, content_type, mode, permit)
        .await?;
    Ok(response)
}
