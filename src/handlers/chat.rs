//! `POST /v1/chat/completions`.

use axum::{
    body::Bytes,
    extract::{Extension, State},
    http::{HeaderMap, header},
};

use crate::{
    error::ApiError, models::chat::validate_chat_request, observability::RequestMetadata,
    services::upstream::UpstreamResponse, state::SharedState,
};

/// Validates the chat-completion request, acquires an admission-control permit,
/// and forwards the original body to the upstream.
pub(crate) async fn chat_completions(
    State(state): State<SharedState>,
    Extension(metadata): Extension<RequestMetadata>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<UpstreamResponse, ApiError> {
    let mode = validate_chat_request(&body)?;
    let upstream = state.upstream().map_err(ApiError::misconfigured)?;
    let permit = state.admission().acquire().await?;
    let content_type = headers.get(header::CONTENT_TYPE).cloned();

    let response = upstream
        .forward_chat(body, content_type, mode, metadata.header_value, permit)
        .await?;
    Ok(response)
}
