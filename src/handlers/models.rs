//! `GET /v1/models`.

use axum::extract::State;

use crate::{error::ApiError, services::upstream::UpstreamResponse, state::SharedState};

/// Forwards `GET /v1/models` to the configured upstream and returns its response unchanged.
pub(crate) async fn list_models(
    State(state): State<SharedState>,
) -> Result<UpstreamResponse, ApiError> {
    let upstream = state.upstream().map_err(ApiError::misconfigured)?;
    let response = upstream.fetch_models().await?;
    Ok(response)
}
