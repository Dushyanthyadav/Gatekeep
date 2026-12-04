//! Shared state handed to every request handler.

use std::sync::Arc;

use crate::{
    config::{ConfigError, GatewayConfig},
    services::upstream::UpstreamClient,
};

/// Cheaply cloneable handle to [`AppState`], as stored in the Axum router.
pub(crate) type SharedState = Arc<AppState>;

/// Long-lived objects that handlers need, built once at startup.
#[derive(Debug)]
pub(crate) struct AppState {
    /// The upstream client, or the reason it could not be built.
    upstream: Result<UpstreamClient, ConfigError>,
}

impl AppState {
    pub(crate) fn new(config: &GatewayConfig) -> Self {
        let upstream = config
            .validate()
            .map(|()| UpstreamClient::new(&config.upstream_base_url, config.upstream_timeout));
        Self { upstream }
    }

    /// Returns the upstream client, or the configuration error that prevented building it.
    pub(crate) fn upstream(&self) -> Result<&UpstreamClient, &ConfigError> {
        self.upstream.as_ref()
    }
}
