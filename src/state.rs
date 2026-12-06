//! Shared state handed to every request handler.

use std::sync::Arc;

use crate::{
    config::{ConfigError, GatewayConfig},
    observability::Metrics,
    services::{admission::AdmissionController, upstream::UpstreamClient},
};

/// Cheaply cloneable handle to [`AppState`], as stored in the Axum router.
pub(crate) type SharedState = Arc<AppState>;

/// Long-lived objects that handlers need, built once at startup.
#[derive(Debug)]
pub(crate) struct AppState {
    admission: AdmissionController,
    metrics: Metrics,
    /// The upstream client, or the reason it could not be built.
    upstream: Result<UpstreamClient, ConfigError>,
}

impl AppState {
    pub(crate) fn new(config: &GatewayConfig) -> Self {
        let metrics = Metrics::new();
        let admission = AdmissionController::new(
            config.max_active_requests,
            config.max_queued_requests,
            config.max_queue_wait,
            metrics.clone(),
        );
        let upstream = config
            .validate()
            .map(|()| UpstreamClient::new(&config.upstream_base_url, config.upstream_timeout));
        Self {
            admission,
            metrics,
            upstream,
        }
    }

    /// Returns the admission controller guarding active upstream concurrency.
    pub(crate) fn admission(&self) -> &AdmissionController {
        &self.admission
    }

    /// Returns process-local gateway request metrics.
    pub(crate) fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Returns the upstream client, or the configuration error that prevented building it.
    pub(crate) fn upstream(&self) -> Result<&UpstreamClient, &ConfigError> {
        self.upstream.as_ref()
    }
}
